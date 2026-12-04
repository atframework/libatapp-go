package etcdcli

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
	"golang.org/x/crypto/ocsp"
)

func readPEM(path, format, label, password string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	switch strings.ToUpper(format) {
	case "", "PEM":
	case "DER":
		data = pem.EncodeToMemory(&pem.Block{Type: label, Bytes: data})
	default:
		return nil, fmt.Errorf("unsupported etcd %s format %q", label, format)
	}
	if password != "" {
		block, rest := pem.Decode(data)
		if block != nil && x509.IsEncryptedPEMBlock(block) { //nolint:staticcheck // Read existing password-protected etcd client keys.
			plain, err := x509.DecryptPEMBlock(block, []byte(password)) //nolint:staticcheck // Legacy PEM input from the shared configuration.
			if err != nil {
				return nil, err
			}
			data = append(pem.EncodeToMemory(&pem.Block{Type: block.Type, Bytes: plain}), rest...)
		}
	}
	return data, nil
}

// OpenSSL uses AES128-GCM-SHA256 where Go uses TLS_RSA_WITH_AES_128_GCM_SHA256.
func cipherName(name string) string {
	s := strings.TrimPrefix(strings.ToUpper(name), "TLS_")
	s = strings.ReplaceAll(s, "_WITH_", "_")
	s = strings.TrimPrefix(s, "RSA_")
	s = strings.NewReplacer("AES_", "AES", "_CBC", "", "_POLY1305_SHA256", "_POLY1305", "_", "-").Replace(s)
	return s
}

func matchCipherRule(rule string, available []*tls.CipherSuite) []uint16 {
	upper := strings.ToUpper(rule)
	var selected []*tls.CipherSuite
	for _, suite := range available {
		if suite.ID >= tls.TLS_AES_128_GCM_SHA256 && suite.ID <= tls.TLS_CHACHA20_POLY1305_SHA256 {
			continue
		}
		name, opensslName := strings.ToUpper(suite.Name), cipherName(suite.Name)
		match := strings.EqualFold(rule, suite.Name) || strings.EqualFold(rule, opensslName)
		switch upper {
		case "ALL", "COMPLEMENTOFALL":
			match = true
		case "DEFAULT":
			for _, secure := range tls.CipherSuites() {
				if secure.ID == suite.ID {
					match = true
					break
				}
			}
		case "COMPLEMENTOFDEFAULT":
			match = true
			for _, secure := range tls.CipherSuites() {
				if secure.ID == suite.ID {
					match = false
					break
				}
			}
		case "HIGH":
			match = !strings.Contains(name, "NULL") && !strings.Contains(name, "RC4") && !strings.Contains(name, "DES") && !strings.Contains(name, "MD5") || strings.Contains(name, "GCM") || strings.Contains(name, "CHACHA20")
		case "MEDIUM":
			match = strings.Contains(name, "3DES") || strings.Contains(name, "RC4")
		case "LOW", "eNULL", "NULL":
			match = strings.Contains(name, "NULL") || strings.Contains(name, "_DES_")
		case "aNULL":
			match = strings.Contains(name, "_anon_") || strings.Contains(name, "_ANON_")
		case "AES":
			match = strings.Contains(name, "AES")
		case "AES128":
			match = strings.Contains(name, "AES_128") || strings.Contains(name, "AES128")
		case "AES256":
			match = strings.Contains(name, "AES_256") || strings.Contains(name, "AES256")
		case "AESGCM":
			match = strings.Contains(name, "GCM")
		case "CHACHA20":
			match = strings.Contains(name, "CHACHA20")
		case "ECDHE", "EECDH":
			match = strings.Contains(name, "ECDHE")
		case "ECDH":
			match = strings.Contains(name, "ECDH")
		case "DHE", "EDH":
			match = strings.Contains(name, "DHE")
		case "RSA":
			match = strings.Contains(name, "RSA")
		case "SHA", "SHA1":
			match = strings.HasSuffix(name, "SHA") || strings.Contains(name, "SHA1")
		case "SHA256":
			match = strings.Contains(name, "SHA256")
		case "SHA384":
			match = strings.Contains(name, "SHA384")
		case "MD5":
			match = strings.Contains(name, "MD5")
		case "TLSV1.2":
			match = strings.Contains(name, "ECDHE") || strings.Contains(name, "DHE") || strings.Contains(name, "GCM") || strings.Contains(name, "CHACHA20")
		}
		if match {
			selected = append(selected, suite)
		}
	}
	result := make([]uint16, len(selected))
	for i, suite := range selected {
		result[i] = suite.ID
	}
	return result
}

func cipherStrength(id uint16) int {
	name := tls.CipherSuiteName(id)
	switch {
	case strings.Contains(name, "256"), strings.Contains(name, "CHACHA20"):
		return 256
	case strings.Contains(name, "128"):
		return 128
	case strings.Contains(name, "3DES"):
		return 112
	default:
		return 0
	}
}

func configureCiphers(conf *tls.Config, list, tls13 string) error {
	if list != "" {
		available := append(tls.CipherSuites(), tls.InsecureCipherSuites()...)
		killed := make(map[uint16]bool)
		for _, rule := range strings.FieldsFunc(list, func(r rune) bool { return r == ':' || r == ',' || r == ' ' }) {
			if strings.HasPrefix(rule, "@SECLEVEL=") {
				continue
			}
			if rule == "@STRENGTH" {
				sort.SliceStable(conf.CipherSuites, func(i, j int) bool {
					return cipherStrength(conf.CipherSuites[i]) > cipherStrength(conf.CipherSuites[j])
				})
				continue
			}
			operation := byte('+')
			expression := rule
			if rule[0] == '+' || rule[0] == '-' || rule[0] == '!' {
				operation, expression = rule[0], rule[1:]
			}
			matches := matchCipherRule(expression, available)
			if len(matches) == 0 {
				return fmt.Errorf("unsupported etcd TLS cipher rule %q", expression)
			}
			if operation == '!' {
				for _, id := range matches {
					killed[id] = true
				}
			}
			if operation == '-' || operation == '!' {
				filtered := conf.CipherSuites[:0]
				for _, id := range conf.CipherSuites {
					if !slicesContains(matches, id) {
						filtered = append(filtered, id)
					}
				}
				conf.CipherSuites = filtered
				continue
			}
			if operation == '+' {
				filtered := conf.CipherSuites[:0]
				for _, id := range conf.CipherSuites {
					if !slicesContains(matches, id) {
						filtered = append(filtered, id)
					}
				}
				conf.CipherSuites = filtered
			}
			for _, id := range matches {
				if !killed[id] && !slicesContains(conf.CipherSuites, id) {
					conf.CipherSuites = append(conf.CipherSuites, id)
				}
			}
		}
		if len(conf.CipherSuites) == 0 {
			return fmt.Errorf("no supported etcd TLS cipher in %q", list)
		}
	}
	if tls13 != "" {
		allowed := map[string]bool{}
		valid := map[string]bool{}
		for _, id := range []uint16{tls.TLS_AES_128_GCM_SHA256, tls.TLS_AES_256_GCM_SHA384, tls.TLS_CHACHA20_POLY1305_SHA256} {
			valid[tls.CipherSuiteName(id)] = true
		}
		for _, name := range strings.FieldsFunc(tls13, func(r rune) bool { return r == ':' || r == ',' || r == ' ' }) {
			upper := strings.ToUpper(name)
			if !valid[upper] {
				return fmt.Errorf("unsupported etcd TLS 1.3 cipher %q", name)
			}
			allowed[upper] = true
		}
		if len(allowed) == 0 {
			return fmt.Errorf("no supported etcd TLS 1.3 cipher in %q", tls13)
		}
		previous := conf.VerifyConnection
		conf.VerifyConnection = func(state tls.ConnectionState) error {
			if previous != nil {
				if err := previous(state); err != nil {
					return err
				}
			}
			if state.Version == tls.VersionTLS13 && !allowed[tls.CipherSuiteName(state.CipherSuite)] {
				return fmt.Errorf("etcd TLS 1.3 cipher %s is excluded by configuration", tls.CipherSuiteName(state.CipherSuite))
			}
			return nil
		}
	}
	return nil
}

func slicesContains(values []uint16, target uint16) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}
func verifyStapledOCSP(state tls.ConnectionState) error {
	if len(state.OCSPResponse) == 0 || len(state.PeerCertificates) == 0 {
		return nil
	}
	leaf := state.PeerCertificates[0]
	issuer := leaf
	if len(state.VerifiedChains) > 0 && len(state.VerifiedChains[0]) > 1 {
		issuer = state.VerifiedChains[0][1]
	} else if len(state.PeerCertificates) > 1 {
		issuer = state.PeerCertificates[1]
	}
	response, err := ocsp.ParseResponseForCert(state.OCSPResponse, leaf, issuer)
	if err != nil {
		return fmt.Errorf("invalid etcd OCSP response: %w", err)
	}
	if response.Status != ocsp.Good {
		return fmt.Errorf("etcd certificate OCSP status is %d", response.Status)
	}
	now := time.Now()
	if !response.NextUpdate.IsZero() && now.After(response.NextUpdate) {
		return errors.New("expired etcd OCSP response")
	}
	if !response.ThisUpdate.IsZero() && response.ThisUpdate.After(now.Add(5*time.Minute)) {
		return errors.New("etcd OCSP response is from the future")
	}
	return nil
}

func registryTLS(ssl *pb.AtappEtcdSsl, proxy bool) (*tls.Config, error) {
	conf := &tls.Config{InsecureSkipVerify: !ssl.GetVerifyPeer()}
	switch strings.ToLower(ssl.GetSslMinVersion()) {
	case "tlsv1.3", "tlsv13":
		conf.MinVersion = tls.VersionTLS13
	case "tlsv1.2", "tlsv12":
		conf.MinVersion = tls.VersionTLS12
	case "tlsv1.1", "tlsv11", "tlsv1":
		conf.MinVersion = tls.VersionTLS11
	}
	ca, cert, key := ssl.GetSslCaCert(), ssl.GetSslClientCert(), ssl.GetSslClientKey()
	ct, kt, passwd := ssl.GetSslClientCertType(), ssl.GetSslClientKeyType(), ssl.GetSslClientKeyPasswd()
	if proxy {
		ca, cert, key = ssl.GetSslProxyCaCert(), ssl.GetSslProxyCert(), ssl.GetSslProxyKey()
		ct, kt, passwd = ssl.GetSslProxyCertType(), ssl.GetSslProxyKeyType(), ssl.GetSslProxyKeyPasswd()
	}
	if ca != "" {
		data, err := os.ReadFile(ca)
		if err != nil {
			return nil, err
		}
		conf.RootCAs = x509.NewCertPool()
		if !conf.RootCAs.AppendCertsFromPEM(data) {
			return nil, fmt.Errorf("invalid etcd CA certificate in %s", ca)
		}
	}
	if cert != "" || key != "" {
		if key == "" {
			key = cert
		}
		certData, err := readPEM(cert, ct, "CERTIFICATE", "")
		if err != nil {
			return nil, err
		}
		keyData, err := readPEM(key, kt, "PRIVATE KEY", passwd)
		if err != nil {
			return nil, err
		}
		pair, err := tls.X509KeyPair(certData, keyData)
		if err != nil {
			return nil, err
		}
		conf.Certificates = []tls.Certificate{pair}
	}
	if err := configureCiphers(conf, ssl.GetSslCipherList(), ssl.GetSslCipherListTls13()); err != nil {
		return nil, err
	}
	if ssl.GetVerifyPeer() {
		previous := conf.VerifyConnection
		conf.VerifyConnection = func(state tls.ConnectionState) error {
			if previous != nil {
				if err := previous(state); err != nil {
					return err
				}
			}
			return verifyStapledOCSP(state)
		}
	}
	return conf, nil
}
