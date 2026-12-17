package listener

// Copyright (C) 2022 by RStudio, PBC.

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type IPReporterSuite struct {
	suite.Suite
}

func TestIPReporterSuite(t *testing.T) {
	suite.Run(t, &IPReporterSuite{})
}

func (s *IPReporterSuite) TestNewIPCache() {
	ipRep := &TestIPReporter{}
	result := NewIPCache(ipRep)
	s.NotNil(result)
}

func (s *IPReporterSuite) TestIP() {
	cases := []struct {
		ip       string
		expected string
	}{
		{
			ip:       "127.0.0.1",
			expected: "127.0.0.1",
		},
		{
			ip:       "172.16.0.0",
			expected: "127.0.0.1",
		},
		{
			ip:       "127.0.0.9",
			expected: "127.0.0.1",
		},
	}

	ipRep := &TestIPReporter{}
	p := &IPCache{
		reporter: ipRep,
	}
	for _, i := range cases {
		ipRep.Ip = i.ip
		s.Equal(i.expected, p.IP())
	}
}

func (s *IPReporterSuite) TestStillValidIP() {
	p := &IPCache{}

	tests := []struct {
		ip string

		want bool
	}{
		{ip: "", want: false},
		{ip: "0.0.0.0", want: false},
		{ip: "1.1.1.1", want: false},
		{ip: "127.0.0.1", want: true},
		{ip: "192.168.0.1", want: false},
		{ip: "255.255.255.255", want: false},
	}

	for _, test := range tests {
		s.Equal(test.want, p.stillValidIP(test.ip))
	}
}
