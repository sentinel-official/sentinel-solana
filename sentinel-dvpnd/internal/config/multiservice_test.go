package config_test

import (
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/solana-foundation/solana-go/v2"
	"github.com/stretchr/testify/require"

	"github.com/sentinel-official/sentinel-dvpnd/internal/config"
	"github.com/sentinel-official/sentinel-go-sdk/v3/amneziawg"
	"github.com/sentinel-official/sentinel-go-sdk/v3/cli"
	"github.com/sentinel-official/sentinel-go-sdk/v3/daemon/instance"
	"github.com/sentinel-official/sentinel-go-sdk/v3/hysteria2"
	"github.com/sentinel-official/sentinel-go-sdk/v3/openvpn"
	"github.com/sentinel-official/sentinel-go-sdk/v3/service"
	"github.com/sentinel-official/sentinel-go-sdk/v3/v2ray"
	"github.com/sentinel-official/sentinel-go-sdk/v3/validate"
	"github.com/sentinel-official/sentinel-go-sdk/v3/wireguard"
	"github.com/sentinel-official/sentinel-go-sdk/v3/xray"
)

// ─── Helpers ───

var allServices = []service.Name{
	wireguard.Name, amneziawg.Name, v2ray.Name, xray.Name, openvpn.Name, hysteria2.Name,
}

// saveMultiNode writes a node home serving `names` (primary first), each with its default server
// config; tunnel protocols get distinct /24s (10.200+i.0.1/24) unless `addresses` overrides one.
func saveMultiNode(t *testing.T, names []service.Name, addresses map[service.Name]string) string {
	t.Helper()

	home := t.TempDir()
	file := config.DefaultFile(cli.NetworkLocalnet)
	file.Daemon.Role = config.RoleNode
	cfg := config.DefaultNode()
	cfg.API.Hosts = []string{"203.0.113.1"}
	cfg.Country = "DE"
	cfg.ID = strings.Repeat("a", 64)
	cfg.Owner = (solana.PublicKey{1}).String()
	cfg.Service = names[0].String()

	if len(names) > 1 {
		cfg.Services = make([]string, len(names))
		for i, n := range names {
			cfg.Services[i] = n.String()
		}
	}

	require.NoError(t, config.Save(home, file, cfg))

	for i, name := range names {
		subnet := addresses[name]
		if subnet == "" {
			subnet = "10." + strconv.Itoa(200+i) + ".0.1/24"
		}

		require.NoError(t, config.SaveService(home, name, defaultServer(t, name, subnet)))
	}

	return home
}

func defaultServer(t *testing.T, name service.Name, subnet string) any {
	t.Helper()

	switch name {
	case wireguard.Name:
		c := wireguard.DefaultServerConfig()
		c.Addresses = []string{subnet}

		return c
	case amneziawg.Name:
		c := amneziawg.DefaultServerConfig()
		c.Addresses = []string{subnet}

		return c
	case openvpn.Name:
		c := openvpn.DefaultServerConfig()
		c.Addresses = []string{subnet}

		return c
	case v2ray.Name:
		return v2ray.DefaultServerConfig()
	case xray.Name:
		return xray.DefaultServerConfig()
	case hysteria2.Name:
		return hysteria2.DefaultServerConfig()
	default:
		t.Fatalf("no default server config for %s", name)

		return nil
	}
}

func skipUnlessLinux(t *testing.T) {
	t.Helper()

	if runtime.GOOS != goosLinux {
		t.Skip("the node role is supported on linux only")
	}
}

// ─── Config shapes ───

func TestNode_ServiceNames(t *testing.T) {
	t.Parallel()

	single := config.Node{Service: "v2ray"}
	require.Equal(t, []string{"v2ray"}, single.ServiceNames())
	require.False(t, single.MultiService())

	multi := config.Node{Service: "wireguard", Services: []string{"v2ray", "wireguard"}}
	require.Equal(t, []string{"v2ray", "wireguard"}, multi.ServiceNames())
	require.True(t, multi.MultiService())
}

func TestLoad_SingleServiceUnchanged(t *testing.T) {
	t.Parallel()
	skipUnlessLinux(t)

	home := saveMultiNode(t, []service.Name{openvpn.Name}, nil)

	loaded, err := config.Load("n0", home, newFlags(t))
	require.NoError(t, err)
	require.Equal(t, "openvpn", loaded.Node.Service)
	require.Empty(t, loaded.Node.Services)
	require.Len(t, loaded.Services, 1)
	require.Contains(t, loaded.Services, openvpn.Name)
}

func TestLoad_MultiService(t *testing.T) {
	t.Parallel()
	skipUnlessLinux(t)

	names := []service.Name{v2ray.Name, wireguard.Name, hysteria2.Name}
	home := saveMultiNode(t, names, nil)

	loaded, err := config.Load("n0", home, newFlags(t))
	require.NoError(t, err)
	require.Equal(t, "v2ray", loaded.Node.Service, "service is normalized to the primary")
	require.Len(t, loaded.Services, 3)

	for _, name := range names {
		require.Contains(t, loaded.Services, name)
	}
}

func TestLoad_AllSixServices(t *testing.T) {
	t.Parallel()
	skipUnlessLinux(t)

	loaded, err := config.Load("n0", saveMultiNode(t, allServices, nil), newFlags(t))
	require.NoError(t, err)
	require.Len(t, loaded.Services, 6)
}

func TestLoad_ServicesRejects(t *testing.T) {
	t.Parallel()
	skipUnlessLinux(t)

	t.Run("duplicate", func(t *testing.T) {
		t.Parallel()

		home := saveMultiNode(t, []service.Name{wireguard.Name, v2ray.Name}, nil)
		rewriteServices(t, home, "['wireguard', 'v2ray', 'wireguard']")

		_, err := config.Load("n0", home, newFlags(t))
		require.ErrorIs(t, err, validate.ErrInvalidConfig)
		require.ErrorContains(t, err, "twice")
	})

	t.Run("unknown", func(t *testing.T) {
		t.Parallel()

		home := saveMultiNode(t, []service.Name{wireguard.Name, v2ray.Name}, nil)
		rewriteServices(t, home, "['wireguard', 'ipsec']")

		_, err := config.Load("n0", home, newFlags(t))
		require.ErrorIs(t, err, service.ErrUnknownName)
	})

	t.Run("missing protocol config", func(t *testing.T) {
		t.Parallel()

		home := saveMultiNode(t, []service.Name{wireguard.Name, v2ray.Name}, nil)
		rewriteServices(t, home, "['wireguard', 'v2ray', 'openvpn']")

		_, err := config.Load("n0", home, newFlags(t))
		require.Error(t, err)
		require.ErrorContains(t, err, filepath.Join("openvpn", config.FileName))
	})

	t.Run("overlapping subnets", func(t *testing.T) {
		t.Parallel()

		home := saveMultiNode(t, []service.Name{wireguard.Name, amneziawg.Name}, map[service.Name]string{
			wireguard.Name: "10.9.8.1/24",
			amneziawg.Name: "10.9.8.1/24",
		})

		_, err := config.Load("n0", home, newFlags(t))
		require.ErrorIs(t, err, validate.ErrInvalidConfig)
		require.ErrorContains(t, err, "overlap")
	})

	t.Run("overlap by containment", func(t *testing.T) {
		t.Parallel()

		home := saveMultiNode(t, []service.Name{wireguard.Name, openvpn.Name}, map[service.Name]string{
			wireguard.Name: "10.9.0.1/16",
			openvpn.Name:   "10.9.8.1/24",
		})

		_, err := config.Load("n0", home, newFlags(t))
		require.ErrorIs(t, err, validate.ErrInvalidConfig)
	})
}

// rewriteServices replaces the `services = [...]` line in the node's config.toml.
func rewriteServices(t *testing.T, home, list string) {
	t.Helper()

	path := filepath.Join(home, config.FileName)
	raw := readFile(t, path)

	lines := strings.Split(raw, "\n")
	for i, line := range lines {
		if strings.HasPrefix(strings.TrimSpace(line), "services") {
			lines[i] = "services = " + list
		}
	}

	writeFile(t, path, strings.Join(lines, "\n"))
}

func readFile(t *testing.T, path string) string {
	t.Helper()

	raw, err := os.ReadFile(path) //#nosec G304 -- test temp dir
	require.NoError(t, err)

	return string(raw)
}

func writeFile(t *testing.T, path, text string) {
	t.Helper()
	require.NoError(t, os.WriteFile(path, []byte(text), 0o600))
}

// ─── Placement ───

func TestPlacement_SingleKeepsTagNames(t *testing.T) {
	t.Parallel()

	for _, name := range allServices {
		loaded := &config.Loaded{Dir: t.TempDir(), Node: &config.Node{Service: name.String()}, Role: config.RoleNode, Tag: "n0"}
		p := config.LoadedDerivePlacement(loaded, name, goosLinux)
		require.Equal(t, "dvpn-n0", p.Interface, name)
		require.Equal(t, instance.ProductName+"-n0", p.Table, name)
	}
}

func TestPlacement_MultiUniqueAndValid(t *testing.T) {
	t.Parallel()

	names := make([]string, len(allServices))
	for i, n := range allServices {
		names[i] = n.String()
	}

	for _, tag := range []instance.Tag{"n0", "n12", "n999999999"} {
		loaded := &config.Loaded{
			Dir:  t.TempDir(),
			Node: &config.Node{Service: names[0], Services: names},
			Role: config.RoleNode,
			Tag:  tag,
		}

		ifaces := map[string]service.Name{}
		tables := map[string]service.Name{}

		for _, name := range allServices {
			p := config.LoadedDerivePlacement(loaded, name, goosLinux)
			require.NoError(t, service.ValidateInterfaceName(p.Interface), "%s %s", tag, p.Interface)
			require.NotEqual(t, tag.Interface(), p.Interface, "multi must not reuse the single name")
			require.NotContains(t, ifaces, p.Interface, "interface %s shared", p.Interface)
			require.NotContains(t, tables, p.Table, "table %s shared", p.Table)
			ifaces[p.Interface] = name
			tables[p.Table] = name

			single := loaded.SinglePlacement(name)
			require.Equal(t, tag.Interface(), single.Interface)
		}
	}
}

func TestPlacement_ClientUnaffected(t *testing.T) {
	t.Parallel()

	loaded := &config.Loaded{Dir: t.TempDir(), Role: config.RoleClient, Tag: "c0"}
	p := config.LoadedDerivePlacement(loaded, wireguard.Name, goosLinux)
	require.Equal(t, "dvpn-c0", p.Interface)
}
