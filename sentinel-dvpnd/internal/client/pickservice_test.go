package client_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/sentinel-official/sentinel-dvpnd/internal/client"
	"github.com/sentinel-official/sentinel-go-sdk/v3/hysteria2"
	"github.com/sentinel-official/sentinel-go-sdk/v3/openvpn"
	"github.com/sentinel-official/sentinel-go-sdk/v3/service"
	"github.com/sentinel-official/sentinel-go-sdk/v3/v2ray"
	"github.com/sentinel-official/sentinel-go-sdk/v3/wireguard"
)

func TestPickService(t *testing.T) {
	t.Parallel()

	wgV2 := wireguard.Name.Bit() | v2ray.Name.Bit()

	cases := []struct {
		name       string
		preferred  []string
		protocols  uint32
		advertised string
		want       string
	}{
		{name: "single-protocol node: advertised, as before",
			preferred: []string{"v2ray", "wireguard"}, protocols: wireguard.Name.Bit(), advertised: "wireguard", want: "wireguard"},
		{name: "single-protocol node with a stale mask: still the advertised one",
			preferred: []string{"v2ray"}, protocols: v2ray.Name.Bit(), advertised: "wireguard", want: "wireguard"},
		{name: "multi: first of the client's preferences the node lists",
			preferred: []string{"v2ray", "wireguard"}, protocols: wgV2, advertised: "wireguard", want: "v2ray"},
		{name: "multi: preference order decides",
			preferred: []string{"wireguard", "v2ray"}, protocols: wgV2, advertised: "v2ray", want: "wireguard"},
		{name: "multi: skips preferences the node does not list",
			preferred: []string{"openvpn", "hysteria2", "v2ray"}, protocols: wgV2, advertised: "wireguard", want: "v2ray"},
		{name: "multi: nothing in common falls back to advertised",
			preferred: []string{"openvpn"}, protocols: wgV2, advertised: "wireguard", want: "wireguard"},
		{name: "unknown names in the preference list are skipped",
			preferred: []string{"ipsec", "v2ray"}, protocols: wgV2, advertised: "wireguard", want: "v2ray"},
		{name: "a single forced protocol (test clients configure one)",
			preferred: []string{"hysteria2"}, protocols: wgV2 | hysteria2.Name.Bit() | openvpn.Name.Bit(), advertised: "wireguard", want: "hysteria2"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := client.PickService(tc.preferred, tc.protocols, mustName(t, tc.advertised))
			require.Equal(t, tc.want, got.String())
		})
	}
}

func mustName(t *testing.T, text string) service.Name {
	t.Helper()

	name, err := service.ParseName(text)
	require.NoError(t, err)

	return name
}
