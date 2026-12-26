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

const (
	formatPEM      = "PEM"
	formatDER      = "DER"
	pemCertificate = "CERTIFICATE"
	pemPrivateKey  = "PRIVATE KEY"
	ocspClockSkew  = 5 * time.Minute
)

const (
	minVersionTLS13      = "tlsv1.3"
	minVersionTLS13Short = "tlsv13"
	minVersionTLS12      = "tlsv1.2"
	minVersionTLS12Short = "tlsv12"
	minVersionTLS11      = "tlsv1.1"
	minVersionTLS11Short = "tlsv11"
	minVersionTLS1       = "tlsv1"
)

func readPEM(path, format, label, password string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	switch strings.ToUpper(format) {
	case "", formatPEM:
	case formatDER:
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
// Suite name fragments used when matching OpenSSL rules against Go names.
const (
	suiteBits128        = "128"
	suiteBits256        = "256"
	suiteTLSPrefix      = "TLS_"
	suiteWith           = "_WITH_"
	suiteRSAPrefix      = "RSA_"
	suiteAESPrefix      = "AES_"
	suiteCBC            = "_CBC"
	suitePoly1305SHA256 = "_POLY1305_SHA256"
	suitePoly1305       = "_POLY1305"
	suiteDES            = "_DES_"
	suiteAnonLower      = "_anon_"
	suiteAnonUpper      = "_ANON_"
	suiteAES128         = "AES_128"
	suiteAES256         = "AES_256"
)

const (
	cipherNull     = "NULL"
	cipherRC4      = "RC4"
	cipherDES      = "DES"
	cipher3DES     = "3DES"
	cipherMD5      = "MD5"
	cipherGCM      = "GCM"
	cipherChaCha20 = "CHACHA20"
	cipherAES      = "AES"
	cipherAES128   = "AES128"
	cipherAES256   = "AES256"
	cipherAESGCM   = "AESGCM"
	cipherECDHE    = "ECDHE"
	cipherEECDH    = "EECDH"
	cipherECDH     = "ECDH"
	cipherDHE      = "DHE"
	cipherEDH      = "EDH"
	cipherRSA      = "RSA"
	cipherSHA      = "SHA"
	cipherSHA1     = "SHA1"
	cipherSHA256   = "SHA256"
	cipherSHA384   = "SHA384"
)

func cipherName(name string) string {
	s := strings.TrimPrefix(strings.ToUpper(name), suiteTLSPrefix)
	s = strings.ReplaceAll(s, suiteWith, "_")
	s = strings.TrimPrefix(s, suiteRSAPrefix)
	s = strings.NewReplacer(suiteAESPrefix, cipherAES, suiteCBC, "", suitePoly1305SHA256, suitePoly1305, "_", "-").Replace(s)
	return s
}

const (
	ruleAll                      = "ALL"
	ruleComplementOfAll          = "COMPLEMENTOFALL"
	ruleDefault                  = "DEFAULT"
	ruleComplementOfDefault      = "COMPLEMENTOFDEFAULT"
	ruleHigh                     = "HIGH"
	ruleMedium                   = "MEDIUM"
	ruleLow                      = "LOW"
	ruleENull                    = "eNULL"
	ruleANull                    = "aNULL"
	ruleTLS12                    = "TLSV1.2"
	ruleSecurityLevelPrefix      = "@SECLEVEL="
	ruleStrength                 = "@STRENGTH"
	cipherAppend            byte = '+'
	cipherRemove            byte = '-'
	cipherExclude           byte = '!'
)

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
		case ruleAll, ruleComplementOfAll:
			match = true
		case ruleDefault:
			for _, secure := range tls.CipherSuites() {
				if secure.ID == suite.ID {
					match = true
					break
				}
			}
		case ruleComplementOfDefault:
			match = true
			for _, secure := range tls.CipherSuites() {
				if secure.ID == suite.ID {
					match = false
					break
				}
			}
		case ruleHigh:
			match = !strings.Contains(name, cipherNull) && !strings.Contains(name, cipherRC4) &&
				!strings.Contains(name, cipherDES) && !strings.Contains(name, cipherMD5) ||
				strings.Contains(name, cipherGCM) || strings.Contains(name, cipherChaCha20)
		case ruleMedium:
			match = strings.Contains(name, cipher3DES) || strings.Contains(name, cipherRC4)
		case ruleLow, ruleENull, cipherNull:
			match = strings.Contains(name, cipherNull) || strings.Contains(name, suiteDES)
		case ruleANull:
			match = strings.Contains(name, suiteAnonLower) || strings.Contains(name, suiteAnonUpper)
		case cipherAES:
			match = strings.Contains(name, cipherAES)
		case cipherAES128:
			match = strings.Contains(name, suiteAES128) || strings.Contains(name, cipherAES128)
		case cipherAES256:
			match = strings.Contains(name, suiteAES256) || strings.Contains(name, cipherAES256)
		case cipherAESGCM:
			match = strings.Contains(name, cipherGCM)
		case cipherChaCha20:
			match = strings.Contains(name, cipherChaCha20)
		case cipherECDHE, cipherEECDH:
			match = strings.Contains(name, cipherECDHE)
		case cipherECDH:
			match = strings.Contains(name, cipherECDH)
		case cipherDHE, cipherEDH:
			match = strings.Contains(name, cipherDHE)
		case cipherRSA:
			match = strings.Contains(name, cipherRSA)
		case cipherSHA, cipherSHA1:
			match = strings.HasSuffix(name, cipherSHA) || strings.Contains(name, cipherSHA1)
		case cipherSHA256:
			match = strings.Contains(name, cipherSHA256)
		case cipherSHA384:
			match = strings.Contains(name, cipherSHA384)
		case cipherMD5:
			match = strings.Contains(name, cipherMD5)
		case ruleTLS12:
			match = strings.Contains(name, cipherECDHE) || strings.Contains(name, cipherDHE) ||
				strings.Contains(name, cipherGCM) || strings.Contains(name, cipherChaCha20)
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
	const (
		strength256Bit = 256
		strength128Bit = 128
		strength3DES   = 112
	)
	name := tls.CipherSuiteName(id)
	switch {
	case strings.Contains(name, suiteBits256), strings.Contains(name, cipherChaCha20):
		return strength256Bit
	case strings.Contains(name, suiteBits128):
		return strength128Bit
	case strings.Contains(name, cipher3DES):
		return strength3DES
	default:
		return 0
	}
}

func configureCiphers(conf *tls.Config, list, tls13 string) error {
	if list != "" {
		available := append(tls.CipherSuites(), tls.InsecureCipherSuites()...)
		killed := make(map[uint16]bool)
		for _, rule := range strings.FieldsFunc(list, func(r rune) bool { return r == ':' || r == ',' || r == ' ' }) {
			if strings.HasPrefix(rule, ruleSecurityLevelPrefix) {
				continue
			}
			if rule == ruleStrength {
				sort.SliceStable(conf.CipherSuites, func(i, j int) bool {
					return cipherStrength(conf.CipherSuites[i]) > cipherStrength(conf.CipherSuites[j])
				})
				continue
			}
			operation := cipherAppend
			expression := rule
			if rule[0] == cipherAppend || rule[0] == cipherRemove || rule[0] == cipherExclude {
				operation, expression = rule[0], rule[1:]
			}
			matches := matchCipherRule(expression, available)
			if len(matches) == 0 {
				return fmt.Errorf("unsupported etcd TLS cipher rule %q", expression)
			}
			if operation == cipherExclude {
				for _, id := range matches {
					killed[id] = true
				}
			}
			if operation == cipherRemove || operation == cipherExclude {
				filtered := conf.CipherSuites[:0]
				for _, id := range conf.CipherSuites {
					if !slicesContains(matches, id) {
						filtered = append(filtered, id)
					}
				}
				conf.CipherSuites = filtered
				continue
			}
			if operation == cipherAppend {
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
	if !response.ThisUpdate.IsZero() && response.ThisUpdate.After(now.Add(ocspClockSkew)) {
		return errors.New("etcd OCSP response is from the future")
	}
	return nil
}

func registryTLS(ssl *pb.AtappEtcdSsl, proxy bool) (*tls.Config, error) {
	conf := &tls.Config{InsecureSkipVerify: !ssl.GetVerifyPeer()}
	switch strings.ToLower(ssl.GetSslMinVersion()) {
	case minVersionTLS13, minVersionTLS13Short:
		conf.MinVersion = tls.VersionTLS13
	case minVersionTLS12, minVersionTLS12Short:
		conf.MinVersion = tls.VersionTLS12
	case minVersionTLS11, minVersionTLS11Short, minVersionTLS1:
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
		certData, err := readPEM(cert, ct, pemCertificate, "")
		if err != nil {
			return nil, err
		}
		keyData, err := readPEM(key, kt, pemPrivateKey, passwd)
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
