package wgcore

import (
	"net/netip"

	"github.com/rs/zerolog"

	"github.com/sentinel-official/sentinel-go-sdk/v3/service"
)

var ErrNameFileEmpty = errNameFileEmpty

func AllowedIPs(goos string) string { return allowedIPs(goos) }

func AllowedIPsExcluding(goos string, exclude []netip.Addr) string {
	return allowedIPsExcluding(goos, exclude)
}

func ClientPrivateKey[E service.Validator](c *Client[E]) string { return c.privateKey }

func ClientPublicKey[E service.Validator](c *Client[E]) string { return c.publicKey }

func InterfaceFromNameFile(dir, iface string) (string, error) {
	return interfaceFromNameFile(dir, iface)
}

func NewClientForTest[E service.Validator](v Variant, p service.Placement, log zerolog.Logger, r runner) *Client[E] {
	return newClient[E](v, p, log, r)
}

func NewQuickRunnerForTest(v Variant, goos string, exec execFunc) runner {
	cli := wgCLI{binary: v.Binary, exec: exec}

	return quickRunner{
		wgCLI:           cli,
		confinable:      v.Confinable,
		goos:            goos,
		runDir:          v.RunDir,
		tunnelBinary:    v.TunnelBinary,
		userspaceBinary: v.UserspaceBinary,
	}
}

func NewWindowsServiceRunnerForTest(
	binary, serviceBinary, tunnelServicePrefix string,
	exec execFunc,
	installed installedFunc,
) runner {
	cli := wgCLI{binary: binary, exec: exec}

	return windowsServiceRunner{
		installed:           installed,
		serviceBinary:       serviceBinary,
		tunnelServicePrefix: tunnelServicePrefix,
		wgCLI:               cli,
	}
}

func ParseTransfer(out string) (map[string]service.PeerStats, error) { return parseTransfer(out) }
