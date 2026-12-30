package utils

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestConnectionErrorNamesAddressAndReason(t *testing.T) {
	const password = "s3cr3t-probe"
	url := "mongodb://probeuser:" + password + "@127.0.0.1:1/?serverSelectionTimeoutMS=200&connectTimeoutMS=200"

	_, err := NewMongoCommunityConn(url, ConnectModePrimary, true)
	assert.Error(t, err)

	msg := err.Error()
	assert.NotContains(t, msg, password)
	assert.True(t, strings.HasPrefix(msg, "ping to 127.0.0.1:1 failed: "), msg)
	assert.Contains(t, msg, "server selection")
}

func TestClientConfigErrorNamesOption(t *testing.T) {
	_, err := NewMongoCommunityConn("mongodb://127.0.0.1:27119/?maxPoolSize=notanumber",
		ConnectModePrimary, true)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "maxPoolSize")
}

func TestConnectionErrorOmitsURIOptionSecrets(t *testing.T) {
	const userPassword = "s3cr3t-user"
	const optionSecret = "s3cr3t-option"
	url := "mongodb://probeuser:" + userPassword + "@127.0.0.1:1/?serverSelectionTimeoutMS=200" +
		"&tlsCertificateKeyFilePassword=" + optionSecret

	_, err := NewMongoCommunityConn(url, ConnectModePrimary, true)
	assert.Error(t, err)

	msg := err.Error()
	assert.NotContains(t, msg, userPassword)
	assert.NotContains(t, msg, optionSecret)
	assert.True(t, strings.HasPrefix(msg, "ping to 127.0.0.1:1 failed: "), msg)
	assert.Contains(t, msg, "server selection")
}

func TestClientConfigErrorHidesOptionValue(t *testing.T) {
	const optionSecret = "s3cr3t-option"
	url := "mongodb://127.0.0.1:27119/?tlsCertificateKeyFilePassword=" + optionSecret + "%zz"

	_, err := NewMongoCommunityConn(url, ConnectModePrimary, true)
	assert.Error(t, err)

	msg := err.Error()
	assert.NotContains(t, msg, optionSecret)
	assert.Equal(t, "invalid MongoDB client configuration: invalid value for a URI option", msg)
}

func TestConnectionErrorHidesPasswordWithUnescapedQuestionMark(t *testing.T) {
	const passwordHead = "Xq9zk"
	const passwordTail = "Zt7mw"
	url := "mongodb://probeuser:" + passwordHead + "?" + passwordTail +
		"@127.0.0.1:1/?serverSelectionTimeoutMS=200&connectTimeoutMS=200"

	_, err := NewMongoCommunityConn(url, ConnectModePrimary, true)
	assert.Error(t, err)

	msg := err.Error()
	assert.NotContains(t, msg, passwordHead)
	assert.NotContains(t, msg, passwordTail)
	assert.True(t, strings.HasPrefix(msg, "ping to 127.0.0.1:1 failed: "), msg)
}

func TestClientConfigErrorCategories(t *testing.T) {
	cases := []struct {
		name string
		url  string
		want string
	}{
		{"no_host", "mongodb://", "URI has no host"},
		{"port_out_of_range", "mongodb://127.0.0.1:99999/", "invalid host or port in the URI"},
		{"non_numeric_port", "mongodb://127.0.0.1:abc/", "invalid host or port in the URI"},
		{"bad_scheme", "http://127.0.0.1:27119/", "unsupported URI scheme"},
		{"bad_read_preference", "mongodb://127.0.0.1:27119/?readPreference=bogus", "invalid readPreference option"},
		{"pool_size_conflict", "mongodb://127.0.0.1:27119/?minPoolSize=100&maxPoolSize=1", "inconsistent pool size options"},
		{"load_balanced_multiple_hosts", "mongodb://127.0.0.1:27119,127.0.0.1:27120/?loadBalanced=true", "loadBalanced cannot be combined with multiple hosts"},
		{"direct_connection_multiple_hosts", "mongodb://127.0.0.1:27119,127.0.0.1:27120/?directConnection=true", "directConnection cannot be combined with multiple hosts"},
		{"unescaped_colon_in_password", "mongodb://u:pa:ss@127.0.0.1:27119/", "unescaped character in URI credentials"},
		{"invalid_option_key", "mongodb://127.0.0.1:27119/?ma%zz=1", "invalid URI option key"},
		{"invalid_password_escape", "mongodb://u:p%zz@127.0.0.1:27119/", "invalid password encoding in the URI"},
		{"invalid_connect_value", "mongodb://127.0.0.1:27119/?connect=bogus", "invalid value for URI option connect"},
		{"invalid_direct_connection_value", "mongodb://127.0.0.1:27119/?directConnection=bogus", "invalid value for URI option directConnection"},
		{"prohibited_password_character", "mongodb://u:p%07@127.0.0.1:27119/", "invalid authentication configuration"},
		{"invalid_auth_mechanism", "mongodb://127.0.0.1:27119/?authMechanism=BOGUS", "invalid authentication mechanism"},
		{"non_alphanumeric_option_name", "mongodb://127.0.0.1:27119/?soc%E2%84%AAettimeoutms=x", "invalid value for a URI option"},
		{"option_value_text_does_not_pick_category", "mongodb://127.0.0.1:27119/?connect=internal%20authenticator", "invalid value for URI option connect"},
		{"tls_ca_file_missing", "mongodb://127.0.0.1:27119/?tls=true&tlsCAFile=/nonexistent/issue51-ca.pem", "unable to read a TLS file"},
		{"tls_cert_key_file_missing", "mongodb://127.0.0.1:27119/?tls=true&tlsCertificateKeyFile=/nonexistent/issue51-key.pem", "unable to read a TLS file"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := NewMongoCommunityConn(c.url, ConnectModePrimary, true)
			assert.Error(t, err)
			assert.Equal(t, "invalid MongoDB client configuration: "+c.want, err.Error())
		})
	}
}
