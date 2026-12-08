package listenerutils

// Copyright (C) 2022 by RStudio, PBC.

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/suite"
)

type ListenerUtilsSuite struct {
	suite.Suite
}

func TestListenerUtilsSuite(t *testing.T) {
	suite.Run(t, &ListenerUtilsSuite{})
}

func (s *ListenerUtilsSuite) TestSafeChannelName() {
	cases := []struct {
		name     string
		expected string
	}{
		{
			name:     "8_CURATED_PACKAGE_ADD_d1cec903-2228-4b71-898d-a1617e3e31bf.gob",
			expected: "8_CURATED_PACKAGE_ADD_d1cec903-2228-4b71-898d-a1617e3e31bf.gob",
		},
		{
			name:     "8_GRAPH_3_222.gob",
			expected: "8_GRAPH_3_222.gob",
		},
		{
			name:     "8_3_1_1_checkpoint_1559062492_c97340db-273e-43c9-89ac-8ddf089a82de.json",
			expected: "0023e24fdf39b0fd8daa2cfbea687f83",
		},
		{
			// at limit for no encoding
			name:     strings.Repeat("|", MaxChannelLen),
			expected: strings.Repeat("|", MaxChannelLen),
		},
		{
			// over limit
			name:     strings.Repeat("|", MaxChannelLen+1),
			expected: "8af2b688da84a75241e1e227afedfd01",
		},
	}
	for _, i := range cases {
		s.Equal(i.expected, SafeChannelName(i.name))
	}
}
