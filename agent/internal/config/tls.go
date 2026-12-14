package config

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
)

// systemCertPool is the system root pool; a test seam.
var systemCertPool = x509.SystemCertPool

// tlsFileError is a TLS setting the agent cannot use: key is its
// configuration key, which the validator reports as its AGENT_* variable, and
// value the setting's value.
type tlsFileError struct {
	key   string
	value any
	err   error
}

func (e *tlsFileError) Error() string { return toEnvVar(e.key) + ": " + e.err.Error() }

func (e *tlsFileError) Unwrap() error { return e.err }

// Load reads one immutable credential generation. Rotate files and restart the
// single agent instance to replace credentials on all HTTP and gRPC transports.
//
// A CA file pins the API to that CA: the pool holds only its certificates, so
// a publicly trusted certificate for the API host is refused. CAAppendSystem
// (AGENT_API_TLS_CA_APPEND_SYSTEM=true) adds the system roots back. Without a
// CA file the transports use the system roots.
func (c TLSConfig) Load() (*tls.Config, error) {
	result, err := c.load()
	if err != nil {
		return nil, err
	}
	return result, nil
}

// load is Load with the failing setting named: each file is checked on its
// own, so the error names the variable to fix. A key pair whose certificate
// file holds a certificate fails on its key.
func (c TLSConfig) load() (*tls.Config, *tlsFileError) {
	result := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: c.InsecureSkipVerify} //nolint:gosec // explicit operator opt-in
	if c.CAFile != "" {
		pemData, err := os.ReadFile(c.CAFile)
		if err != nil {
			return nil, &tlsFileError{"api.tls.ca_file", c.CAFile, fmt.Errorf("read API TLS CA: %w", err)}
		}
		roots := x509.NewCertPool()
		if c.CAAppendSystem {
			system, err := systemCertPool()
			if err != nil {
				return nil, &tlsFileError{"api.tls.ca_append_system", true, fmt.Errorf("read the system roots: %w", err)}
			}
			roots = system
		}
		if !roots.AppendCertsFromPEM(pemData) {
			return nil, &tlsFileError{"api.tls.ca_file", c.CAFile, errors.New("API TLS CA file contains no certificates")}
		}
		result.RootCAs = roots
	}
	if c.ClientCertFile == "" && c.ClientKeyFile == "" {
		return result, nil
	}
	if c.ClientKeyFile == "" {
		return nil, &tlsFileError{"api.tls.client_key_file", "", errors.New("API TLS client certificate and key must be configured together: AGENT_API_TLS_CLIENT_CERT_FILE is set")}
	}
	if c.ClientCertFile == "" {
		return nil, &tlsFileError{"api.tls.client_cert_file", "", errors.New("API TLS client certificate and key must be configured together: AGENT_API_TLS_CLIENT_KEY_FILE is set")}
	}
	certPEM, err := os.ReadFile(c.ClientCertFile)
	if err != nil {
		return nil, &tlsFileError{"api.tls.client_cert_file", c.ClientCertFile, fmt.Errorf("read API TLS client certificate: %w", err)}
	}
	if err := parseLeafCertificate(certPEM); err != nil {
		return nil, &tlsFileError{"api.tls.client_cert_file", c.ClientCertFile, fmt.Errorf("API TLS client certificate: %w", err)}
	}
	keyPEM, err := os.ReadFile(c.ClientKeyFile)
	if err != nil {
		return nil, &tlsFileError{"api.tls.client_key_file", c.ClientKeyFile, fmt.Errorf("read API TLS client key: %w", err)}
	}
	certificate, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, &tlsFileError{"api.tls.client_key_file", c.ClientKeyFile,
			fmt.Errorf("API TLS client key for the certificate in AGENT_API_TLS_CLIENT_CERT_FILE: %w", err)}
	}
	result.Certificates = []tls.Certificate{certificate}
	return result, nil
}

// parseLeafCertificate parses the first CERTIFICATE block of pemData, the
// leaf tls.X509KeyPair checks the key against.
func parseLeafCertificate(pemData []byte) error {
	for block, rest := pem.Decode(pemData); block != nil; block, rest = pem.Decode(rest) {
		if block.Type == "CERTIFICATE" {
			_, err := x509.ParseCertificate(block.Bytes)
			return err
		}
	}
	return errors.New("no CERTIFICATE PEM block")
}
