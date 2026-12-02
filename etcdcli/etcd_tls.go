package etcdcli

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"os"
	"strings"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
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

func configureCiphers(conf *tls.Config, list, tls13 string) error {
	if list != "" {
		available := append(tls.CipherSuites(), tls.InsecureCipherSuites()...)
		for _, name := range strings.FieldsFunc(list, func(r rune) bool { return r == ':' || r == ',' || r == ' ' }) {
			before := len(conf.CipherSuites)
			for _, cs := range available {
				if cs.ID >= tls.TLS_AES_128_GCM_SHA256 && cs.ID <= tls.TLS_CHACHA20_POLY1305_SHA256 {
					continue
				}
				if strings.EqualFold(name, cs.Name) || strings.EqualFold(name, cipherName(cs.Name)) {
					conf.CipherSuites = append(conf.CipherSuites, cs.ID)
					break
				}
			}
			if len(conf.CipherSuites) == before {
				return fmt.Errorf("unsupported etcd TLS cipher rule %q", name)
			}
		}
		if len(conf.CipherSuites) == 0 {
			return fmt.Errorf("no supported etcd TLS cipher in %q", list)
		}
	}
	if tls13 != "" {
		allowed := map[string]bool{}
		for _, name := range strings.FieldsFunc(tls13, func(r rune) bool { return r == ':' || r == ',' || r == ' ' }) {
			allowed[strings.ToUpper(name)] = true
		}
		conf.VerifyConnection = func(state tls.ConnectionState) error {
			if state.Version == tls.VersionTLS13 && !allowed[tls.CipherSuiteName(state.CipherSuite)] {
				return fmt.Errorf("etcd TLS 1.3 cipher %s is excluded by configuration", tls.CipherSuiteName(state.CipherSuite))
			}
			return nil
		}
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
	return conf, nil
}
