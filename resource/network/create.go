package network

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"slices"
	"time"

	"github.com/lxc/incus/v7/shared/api"

	"github.com/OpenViCloud/titan-incus-worker/controlplane"
	"github.com/OpenViCloud/titan-incus-worker/incus/cluster"
	"github.com/OpenViCloud/titan-incus-worker/incus/provider"
	"github.com/OpenViCloud/titan-incus-worker/loop/command"
)

// The network config keys that attach the ACL and set what happens to traffic no rule allows.
const (
	keyAcls           = "security.acls"
	keyDefaultIngress = "security.acls.default.ingress.action"
	keyDefaultEgress  = "security.acls.default.egress.action"
)

// The network config keys that carry public IPv6.
const (
	keyUplink             = "network"
	keyIpv6Address        = "ipv6.address"
	keyIpv6Nat            = "ipv6.nat"
	keyIpv6RouterOnUplink = "volatile.network.ipv6.address"
)

// DefaultAction is what Incus does with traffic of one direction that no rule allows: Deny drops it, Allow lets it
// through. Each policy sets its own direction; Deny on ingress drops what comes from outside the network, while the VMs
// of the network still reach each other (InternalIngress; titan-ops features/network/design.md#firewall-default-policy).
// A missing policy (a command enqueued before the policy was sent) is Allow.
func DefaultAction(policy string) (string, error) {
	switch policy {
	case "", "Allow":
		return "allow", nil
	case "Deny":
		return "drop", nil
	default:
		return "", fmt.Errorf("unknown network policy %q", policy)
	}
}

// DefaultActions are the default actions of the two directions of a network.
type DefaultActions struct {
	Ingress string
	Egress  string
}

func defaultActionsOf(ingressPolicy string, egressPolicy string) (DefaultActions, error) {
	ingress, err := DefaultAction(ingressPolicy)
	if err != nil {
		return DefaultActions{}, err
	}
	egress, err := DefaultAction(egressPolicy)
	if err != nil {
		return DefaultActions{}, err
	}
	return DefaultActions{Ingress: ingress, Egress: egress}, nil
}

// sourceInternal is Incus's name for the addresses of a network's own VMs, as the source of an ACL rule.
const sourceInternal = "@internal"

// InternalIngress is the rule that lets the VMs of a network reach each other when its ingress default drops and its
// egress default allows. Zabbly's 7.0.2 builds from 2026-11-27 on ask both the sender's egress and the receiver's ingress
// about a packet between two VMs; older builds let the egress default decide alone.
// None for an egress default that drops: on those older builds this rule would win over it and open what the customer
// closed.
// The rule has no description: a cluster restore drops a rule whose description is not a firewall rule Titan lists.
func InternalIngress(defaults DefaultActions) []api.NetworkACLRule {
	isNeeded := defaults.Ingress == "drop" && defaults.Egress == "allow"
	if !isNeeded {
		return nil
	}
	return []api.NetworkACLRule{{Action: "allow", Source: sourceInternal, State: "enabled"}}
}

type createPayload struct {
	NetworkId string `json:"networkId"`
	// RequestId names the request this command ends (titan-ops architecture/resource-lifecycle.md#callback-routes).
	RequestId            string `json:"requestId"`
	Name                 string `json:"name"`
	ProjectName          string `json:"projectName"`
	Cidr                 string `json:"cidr"`
	DefaultIngressPolicy string `json:"defaultIngressPolicy"`
	DefaultEgressPolicy  string `json:"defaultEgressPolicy"`
	// Both empty when the network has no public IPv6.
	PublicIpv6Subnet        string `json:"publicIpv6Subnet"`
	PublicIpv6RouterAddress string `json:"publicIpv6RouterAddress"`
}

// statusPending is the Incus status of a network not yet set up on every member of the cluster.
const statusPending = "Pending"

// Settling is how long a create waits for its network to leave Pending, and how often it reads it.
type Settling struct {
	Every  time.Duration
	Within time.Duration
}

// DefaultSettling: the control plane counts a network usable by its status, so a create that ends on Pending leaves
// the tenant a network they cannot use until the reconciler's next cycle
// (titan-ops architecture/resource-lifecycle.md#callback-routes).
var DefaultSettling = Settling{Every: time.Second, Within: 30 * time.Second}

// Create runs network.create: the network's ACL, then an isolated OVN network in the tenant's project that carries
// it. It ends the request Done with the provider id, the subnet and the status Incus shows once the network has left
// Pending or the wait ran out.
type Create struct {
	cp       *controlplane.Client
	clusters cluster.Clusters
	settling Settling
}

func NewCreate(cp *controlplane.Client, clusters cluster.Clusters) *Create {
	return &Create{cp: cp, clusters: clusters, settling: DefaultSettling}
}

func (h *Create) Run(ctx context.Context, leased command.Leased, logger *slog.Logger) error {
	payload, err := decodeCreate(leased)
	if err != nil {
		return err
	}
	address, err := RouterAddress(payload.Cidr)
	if err != nil {
		return command.Permanent(err)
	}
	publicIpv6, err := PublicIpv6Of(payload.PublicIpv6Subnet, payload.PublicIpv6RouterAddress)
	if err != nil {
		return command.Permanent(err)
	}
	defaultActions, err := defaultActionsOf(payload.DefaultIngressPolicy, payload.DefaultEgressPolicy)
	if err != nil {
		return command.Permanent(err)
	}
	cl, err := h.clusters.Cluster(ctx, leased.ClusterId)
	if err != nil {
		return err
	}
	request, err := NetworkRequest(payload, address.Cidr, defaultActions, cl.OvnUplinkNetwork, publicIpv6)
	if err != nil {
		return command.Permanent(fmt.Errorf("cluster %s: %w", leased.ClusterId, err))
	}
	if err := provider.EnsureProject(ctx, cl.Provider, payload.ProjectName); err != nil {
		return err
	}

	// The ACL first: a network cannot name an ACL that does not exist. Already there: an earlier run made it; the
	// name is ours.
	internalIngress := InternalIngress(defaultActions)
	acl := api.NetworkACLsPost{
		NetworkACLPost: api.NetworkACLPost{Name: provider.NetworkAclName(payload.NetworkId)},
		NetworkACLPut:  api.NetworkACLPut{Ingress: internalIngress},
	}
	err = cl.Provider.CreateNetworkACL(ctx, payload.ProjectName, acl)
	aclIsOurs := err != nil && provider.IsAclAlreadyExists(err)
	if err != nil && !aclIsOurs {
		return err
	}
	if aclIsOurs {
		logger.Info("already exists; treating it as ours", "object", acl.Name)
		if err := ensureIngress(ctx, cl.Provider, payload.ProjectName, acl.Name, internalIngress); err != nil {
			return err
		}
	}

	err = cl.Provider.CreateNetwork(ctx, payload.ProjectName, request)
	// 409: an earlier run made it; the name is ours, but that run may have made it with other ACL settings.
	isOurs := err != nil && provider.IsConflict(err)
	if err != nil && !isOurs {
		return err
	}
	if isOurs {
		logger.Info("already exists; treating it as ours", "object", request.Name)
		if err := ensureAclSettings(ctx, cl.Provider, payload.ProjectName, request); err != nil {
			return err
		}
	}
	if err := checkPublicIpv6(ctx, cl.Provider, payload.ProjectName, request.Name, cl.OvnUplinkNetwork, publicIpv6); err != nil {
		return err
	}
	cidr := payload.Cidr
	gateway := address.Gateway
	// Titan chose no CIDR: Incus picked one ("auto"); read it back so Titan records the subnet the VMs get.
	cidrWasChosenByIncus := payload.Cidr == ""
	if cidrWasChosenByIncus {
		picked, err := h.pickedSubnet(ctx, cl, payload)
		if err != nil {
			return err
		}
		cidr = picked.Cidr
		gateway = picked.Gateway
	}
	// A read that fails returns its error: the next lease runs the create again, which finds the network ours.
	status, err := settledStatus(ctx, cl.Provider, payload.ProjectName, request.Name, h.settling)
	if err != nil {
		return err
	}
	observed := &Observation{Status: status, Cidr: cidr, Gateway: gateway}
	return endRequest(ctx, h.cp, payload.NetworkId, payload.RequestId, done(request.Name, observed))
}

// settledStatus reads the network until its status is no longer Pending, and returns the status it read last when the
// wait runs out: the create is done either way, and a status that stays Pending is the reconciler's to report
// (titan-ops architecture/resource-lifecycle.md#kinds).
func settledStatus(ctx context.Context, p provider.Provider, project string, name string,
	settling Settling) (string, error) {
	deadline := time.Now().Add(settling.Within)
	for {
		network, _, err := p.GetNetwork(ctx, project, name)
		if err != nil {
			return "", err
		}
		isSettled := network.Status != statusPending
		if isSettled || !time.Now().Before(deadline) {
			return network.Status, nil
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(settling.Every):
		}
	}
}

func (h *Create) pickedSubnet(ctx context.Context, cl *cluster.Cluster, payload createPayload) (Subnet, error) {
	networks, err := cl.Provider.ListNetworksAllProjects(ctx)
	if err != nil {
		return Subnet{}, err
	}
	name := provider.NetworkName(payload.NetworkId)
	for _, network := range networks {
		isThisOne := network.Name == name && network.Project == payload.ProjectName
		if !isThisOne {
			continue
		}
		subnet, ok := SubnetOf(network.Config["ipv4.address"])
		if !ok {
			return Subnet{}, fmt.Errorf("network %s has no IPv4 subnet (ipv4.address %q)", name, network.Config["ipv4.address"])
		}
		return subnet, nil
	}
	return Subnet{}, fmt.Errorf("network %s is not on the cluster after its create", name)
}

// GiveUp ends the request Failed, with the provider id and subnet when the network exists so its delete still reaches
// Incus.
func (h *Create) GiveUp(ctx context.Context, leased command.Leased, cause error, logger *slog.Logger) error {
	var payload createPayload
	if err := command.DecodePayload(leased, &payload); err != nil {
		return err
	}
	if payload.RequestId == "" {
		logger.Warn("no request id; nothing to end")
		return nil
	}
	if payload.NetworkId == "" {
		return command.Permanent(errors.New("network.create payload lacks networkId: nobody to tell"))
	}
	externalId := ""
	cidr := ""
	gateway := ""
	// Whether Incus holds the network decides whether the control plane keeps the network's /64: a list that
	// failed answers neither, so the next lease sends the give-up again.
	networkExists, err := h.networkExists(ctx, leased.ClusterId, payload)
	if err != nil {
		return err
	}
	if !networkExists {
		h.deleteAcl(ctx, leased.ClusterId, payload)
	}
	if networkExists {
		externalId = provider.NetworkName(payload.NetworkId)
		cidr = payload.Cidr
		address, err := RouterAddress(payload.Cidr)
		if err == nil {
			gateway = address.Gateway
		}
		// Incus chose the subnet: report the one it has, not an empty one Titan would record.
		cidrWasChosenByIncus := payload.Cidr == ""
		if cidrWasChosenByIncus {
			cl, err := h.clusters.Cluster(ctx, leased.ClusterId)
			if err == nil {
				picked, err := h.pickedSubnet(ctx, cl, payload)
				if err == nil {
					cidr = picked.Cidr
					gateway = picked.Gateway
				}
			}
		}
	}
	var observed *Observation
	if cidr != "" || gateway != "" {
		observed = &Observation{Cidr: cidr, Gateway: gateway}
	}
	end := failed(externalId, observed, reasonCreateFailed, cause)
	return endRequest(ctx, h.cp, payload.NetworkId, payload.RequestId, end)
}

// deleteAcl removes the ACL an earlier run made before its network failed: the control plane deletes a network with no
// provider id locally, so no network.delete comes for it. Best effort: a network that does exist after all keeps its
// ACL, because Incus refuses to delete an ACL in use.
func (h *Create) deleteAcl(ctx context.Context, clusterId string, payload createPayload) {
	cl, err := h.clusters.Cluster(ctx, clusterId)
	if err != nil {
		return
	}
	_ = cl.Provider.DeleteNetworkACL(ctx, payload.ProjectName, provider.NetworkAclName(payload.NetworkId))
}

func (h *Create) networkExists(ctx context.Context, clusterId string, payload createPayload) (bool, error) {
	cl, err := h.clusters.Cluster(ctx, clusterId)
	if err != nil {
		// A cluster that is not configured never had the network; a connection that may come back tells nothing yet.
		if !command.IsRetryable(err) {
			return false, nil
		}
		return false, err
	}
	networks, err := cl.Provider.ListNetworksAllProjects(ctx)
	if err != nil {
		return false, err
	}
	name := provider.NetworkName(payload.NetworkId)
	for _, network := range networks {
		if network.Name == name && network.Project == payload.ProjectName {
			return true, nil
		}
	}
	return false, nil
}

func decodeCreate(leased command.Leased) (createPayload, error) {
	var payload createPayload
	if err := command.DecodePayload(leased, &payload); err != nil {
		return createPayload{}, err
	}
	isComplete := payload.NetworkId != "" && payload.RequestId != "" && payload.ProjectName != ""
	if !isComplete {
		return createPayload{}, command.Permanent(errors.New("network.create payload lacks networkId, requestId or projectName"))
	}
	return payload, nil
}

// ensureIngress adds to an existing ACL the ingress rules it lacks, keeping every rule it has.
func ensureIngress(ctx context.Context, p provider.Provider, project string, aclName string, wanted []api.NetworkACLRule) error {
	if len(wanted) == 0 {
		return nil
	}
	existing, etag, err := p.GetNetworkACL(ctx, project, aclName)
	if err != nil {
		return err
	}
	put := existing.Writable()
	changed := false
	for _, rule := range wanted {
		if slices.Contains(put.Ingress, rule) {
			continue
		}
		put.Ingress = append(put.Ingress, rule)
		changed = true
	}
	if !changed {
		return nil
	}
	return p.UpdateNetworkACL(ctx, project, aclName, put, etag)
}

// ensureAclSettings sets the ACL keys of an existing network to the request's, keeping the rest of its config.
func ensureAclSettings(ctx context.Context, p provider.Provider, project string, request api.NetworksPost) error {
	existing, etag, err := p.GetNetwork(ctx, project, request.Name)
	if err != nil {
		return err
	}
	put := existing.Writable()
	if put.Config == nil {
		put.Config = map[string]string{}
	}
	changed := false
	for _, key := range []string{keyAcls, keyDefaultIngress, keyDefaultEgress} {
		if put.Config[key] != request.Config[key] {
			put.Config[key] = request.Config[key]
			changed = true
		}
	}
	if !changed {
		return nil
	}
	return p.UpdateNetwork(ctx, project, request.Name, put, etag)
}

// checkPublicIpv6 reads a network with public IPv6 back and compares it with what was asked. A router at another
// address gets nothing from the static OVH route of the /64 while the network looks healthy, so a difference is
// permanent (titan-ops infra/incus/design.md#ipv6-ovn-uplink). Addresses are compared parsed: Incus may write them another
// way.
func checkPublicIpv6(ctx context.Context, p provider.Provider, project string, name string, uplink string, publicIpv6 PublicIpv6) error {
	if !publicIpv6.IsOn() {
		return nil
	}
	held, _, err := p.GetNetwork(ctx, project, name)
	if err != nil {
		return err
	}
	mismatch := publicIpv6Mismatch(name, held.Config, uplink, publicIpv6)
	if mismatch == nil {
		return nil
	}
	// Left in place, the reconciler would see it Created and VMs would land on a /64 nothing routes to. Once it is
	// gone the give-up reports no network, and the control plane frees the /64.
	if err := p.DeleteNetwork(ctx, project, name); err != nil {
		return fmt.Errorf("%v; deleting it: %w", mismatch, err)
	}
	return command.Permanent(mismatch)
}

func publicIpv6Mismatch(name string, config map[string]string, uplink string, publicIpv6 PublicIpv6) error {
	if config[keyUplink] != uplink {
		return fmt.Errorf("network %s is on uplink %q, want %q", name, config[keyUplink], uplink)
	}
	wantAddress := publicIpv6.NetworkAddress()
	heldAddress, err := netip.ParsePrefix(config[keyIpv6Address])
	if err != nil || heldAddress != wantAddress {
		return fmt.Errorf("network %s has ipv6.address %q, want %q", name, config[keyIpv6Address], wantAddress)
	}
	heldRouter, err := netip.ParseAddr(config[keyIpv6RouterOnUplink])
	if err != nil || heldRouter != publicIpv6.RouterAddress {
		return fmt.Errorf("network %s has its router at %q on the uplink, want %q", name, config[keyIpv6RouterOnUplink], publicIpv6.RouterAddress)
	}
	return nil
}

// NetworkRequest: tenant IPv4 reaches only the VMs of its own network — no router out, no NAT, and two tenants may use
// the same CIDR (titan-ops architecture/vm-network.md#no-ipv4-egress). Without public IPv6 the network has no uplink at all;
// with it, the network goes on the cluster's uplink with its /64, no NAT, and its router at the address the OVH route of
// that /64 points to (titan-ops infra/incus/design.md#ipv6-ovn-uplink). The network carries its ACL, with the default action of
// each direction for traffic no rule allows.
func NetworkRequest(payload createPayload, ipv4Address string, defaultActions DefaultActions, uplink string, publicIpv6 PublicIpv6) (api.NetworksPost, error) {
	config := map[string]string{
		"ipv4.address":    ipv4Address,
		"ipv4.nat":        "false",
		keyIpv6Address:    "none",
		keyUplink:         "none",
		keyAcls:           provider.NetworkAclName(payload.NetworkId),
		keyDefaultIngress: defaultActions.Ingress,
		keyDefaultEgress:  defaultActions.Egress,
	}
	if publicIpv6.IsOn() {
		if uplink == "" {
			return api.NetworksPost{}, errors.New("no OVN uplink network, which public IPv6 needs")
		}
		config[keyUplink] = uplink
		config[keyIpv6Address] = publicIpv6.NetworkAddress().String()
		config[keyIpv6Nat] = "false"
		config[keyIpv6RouterOnUplink] = publicIpv6.RouterAddress.String()
	}
	return api.NetworksPost{
		Name:       provider.NetworkName(payload.NetworkId),
		Type:       "ovn",
		NetworkPut: api.NetworkPut{Config: config, Description: payload.Name},
	}, nil
}
