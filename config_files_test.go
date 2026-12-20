package libatapp

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
	"google.golang.org/protobuf/proto"
)

func TestCppConnectorConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "connector.yaml")
	const data = `atapp:
  bus:
    crypto:
      key_exchange_type: x25519-ml-kem-768
    audp:
      max_udp: 1300
      permissions:
        - {bus_id: 42, outgoing: true}
`
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	app := NewAppInstance()
	if err := app.LoadConfig(path, "atapp", "", nil); err != nil {
		t.Fatal(err)
	}
	bus := app.config.ConfigPb.GetBus()
	if bus.GetCrypto().GetKeyExchangeType() != pb.ATAPP_CRYPTO_KEY_EXCHANGE_TYPE_ATAPP_CRYPTO_KEY_EXCHANGE_X25519_ML_KEM_768 {
		t.Fatal("missing C++ key exchange alias")
	}
	audp := bus.GetAudp()
	if audp.GetMaxUdp() != 1300 || audp.GetDisableSendCoalesce() || len(audp.GetPermissions()) != 1 ||
		audp.Permissions[0].GetBusId() != 42 || !audp.Permissions[0].GetOutgoing() {
		t.Fatal("AUDP configuration differs", audp)
	}
}

func TestCppINIConfiguration(t *testing.T) {
	a := NewAppInstance()
	if err := a.LoadConfig("atapp_configure_loader_test.conf", "atapp", "", nil); err != nil {
		t.Fatal(err)
	}
	cfg := a.config.ConfigPb
	if cfg.GetMetadata().GetLabels()["deployment.region"] != "cn" || len(cfg.GetEtcd().GetHosts()) != 3 || len(cfg.GetBus().GetCrypto().GetAlgorithm()) != 3 {
		t.Fatal(cfg)
	}
	runConfigVerification(t, cfg, a.config.ConfigLog, true)
}
func TestConfigDocumentAndIncludeCycle(t *testing.T) {
	dir := t.TempDir()
	ini := filepath.Join(dir, "entry.conf")
	inc := filepath.Join(dir, "extra.conf")
	for path, txt := range map[string]string{ini: "[atapp]\nname=primary\nconfig.external=" + inc + "\n", inc: "[atapp]\ntype_name=worker\nconfig.external=" + ini + "\n"} {
		if err := os.WriteFile(path, []byte(txt), 0600); err != nil {
			t.Fatal(err)
		}
	}
	yml := filepath.Join(dir, "same.yaml")
	if err := os.WriteFile(yml, []byte("atapp:\n  name: primary\n---\natapp:\n  type_name: worker\n"), 0600); err != nil {
		t.Fatal(err)
	}
	a, b := NewAppInstance(), NewAppInstance()
	if err := a.LoadConfig(ini, "atapp", "", nil); err != nil {
		t.Fatal(err)
	}
	if err := b.LoadConfig(yml, "atapp", "", nil); err != nil {
		t.Fatal(err)
	}
	x, y := a.config.ConfigPb.Clone(), b.config.ConfigPb.Clone()
	x.Identity = ""
	y.Identity = ""
	if x.TypeName != "worker" || x.Name != "primary" || !proto.Equal(x, y) {
		t.Fatal(x, y)
	}
}

func TestININumericMapKeys(t *testing.T) {
	a := NewAppInstance()
	path := filepath.Join(t.TempDir(), "labels.conf")
	data := "[atapp]\nmetadata.labels.0=zero\nmetadata.labels.1=one\nbus.listen.0=loopback://self\n"
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	if err := a.LoadConfig(path, "atapp", "", nil); err != nil {
		t.Fatal(err)
	}
	cfg := a.config.ConfigPb
	if cfg.GetMetadata().GetLabels()["0"] != "zero" || cfg.GetMetadata().GetLabels()["1"] != "one" || len(cfg.GetBus().GetListen()) != 1 {
		t.Fatal(cfg.GetMetadata(), cfg.GetBus().GetListen())
	}
}

func TestOverlayRepeatsAndYAMLPrecedence(t *testing.T) {
	dir := t.TempDir()
	ini, yml := filepath.Join(dir, "base.conf"), filepath.Join(dir, "overlay.yaml")
	if err := os.WriteFile(ini, []byte("[atapp]\nname=ini\netcd.hosts=a\nconfig.external="+yml+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(yml, []byte("atapp:\n  etcd:\n    hosts: b\n---\natapp:\n  name: yaml\n  etcd:\n    hosts: [c]\n"), 0600); err != nil {
		t.Fatal(err)
	}
	a := NewAppInstance()
	if err := a.LoadConfig(ini, "atapp", "", nil); err != nil {
		t.Fatal(err)
	}
	cfg := a.config.ConfigPb
	if cfg.Name != "yaml" || !slices.Equal(cfg.GetEtcd().GetHosts(), []string{"a", "b", "c"}) {
		t.Fatal(cfg.Name, cfg.GetEtcd().GetHosts())
	}
}

func TestCppINIExpressions(t *testing.T) {
	for k, v := range map[string]string{"NAME": "test_app", "TYPE": "gamesvr", "HOST": "conf-host.example.com", "SUFFIX": "BETA", "NESTED_BETA": "beta_nested_value", "LABEL_KEY": "conf_label", "LABEL_VALUE": "conf_label_value", "MISSING_VAR": "", "MISSING1": "", "MISSING2": ""} {
		t.Setenv("ATAPP_EXPR_TEST_"+k, v)
	}
	a := NewAppInstance()
	if err := a.LoadConfig("atapp_configure_expression_test.conf", "atapp", "", nil); err != nil {
		t.Fatal(err)
	}
	cfg := a.config.ConfigPb
	m := cfg.GetMetadata()
	if cfg.Name != "test_app" || cfg.TypeName != "gamesvr" || cfg.Hostname != "conf-host.example.com" || cfg.Identity != "fallback_identity" ||
		m.GetNamespaceName() != "ns_override" || m.GetKind() != "" || m.GetScope() != "multi_level_default" || m.GetName() != "beta_nested_value" ||
		m.GetLabels()["conf_label"] != "conf_label_value" || m.GetLabels()["literal_key"] != "literal_value" {
		t.Fatalf("expression fields: %q %q %q %q %v", cfg.Name, cfg.TypeName, cfg.Hostname, cfg.Identity, m)
	}
}
func FuzzConfigExpression(f *testing.F) {
	for _, v := range []string{"plain", "$VAR", "${A:-${B}}", "${", "$$"} {
		f.Add(v)
	}
	f.Fuzz(func(t *testing.T, input string) { _ = ExpandExpression(input) })
}

func TestBusInheritedLabelsHashOnReload(t *testing.T) {
	a := NewAppInstance()
	path := filepath.Join(t.TempDir(), "labels.yaml")
	load := func(labels string) uint64 {
		t.Helper()
		if err := os.WriteFile(path, []byte("atapp:\n  name: route-1\n  bus:\n    inherited_labels: ["+labels+"]\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := a.LoadConfig(path, "atapp", "", nil); err != nil {
			t.Fatal(err)
		}
		return a.GetBusInheritedLabelsHash()
	}
	first := load("role, region")
	// C++ uses XXH3-128 for the published name and combines sorted XXH3-64 label hashes.
	if got := a.PackDiscovery().GetHashCode(); got != "8519CBADB005495A4C997DF07E3B4244" {
		t.Errorf("route-1 hash_code = %s", got)
	}
	if first != 0x0d78a4e365cee714 {
		t.Errorf("inherited labels hash = %016x", first)
	}
	if a.GetConfig().ConfigPb.Bus.InheritedLabels[0] != "region" || first != load("region, role") || first == load("region") {
		t.Fatal("inherited label ordering or hash")
	}
	a.config.ConfigPb.Name = "route-2"
	a.refreshRuntimeConfigAfterSetup(a.localDiscovery().discovery)
	if got := a.GetHashCode(); got != "AE704F84D24BC2D930D43B554C206AB3" {
		t.Errorf("route-2 hash_code after setup = %s", got)
	}
}

func TestEtcdLoggerFromSharedConfig(t *testing.T) {
	a := NewAppInstance()
	dir := t.TempDir()
	path := filepath.Join(dir, "etcd.yaml")
	conf := "atapp:\n  etcd:\n    log:\n      level: error\n      startup_level: debug\n      category:\n        - name: registry\n          sink:\n            - type: stderr\n"
	if err := os.WriteFile(path, []byte(conf), 0600); err != nil {
		t.Fatal(err)
	}
	if err := a.LoadConfig(path, "atapp", "ATAPP", nil); err != nil {
		t.Fatal(err)
	}
	logger, level, release, err := a.OpenEtcdLogger()
	if err != nil || logger == nil || release == nil || level != "error" || a.GetConfig().ConfigPb.GetEtcd().GetLog().GetStartupLevel() != "debug" {
		t.Fatal(level, err)
	}
	release()
}
