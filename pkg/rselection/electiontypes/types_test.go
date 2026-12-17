package electiontypes

// Copyright (C) 2022 by RStudio, PBC

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/listener"
)

type TypesSuite struct {
	suite.Suite
}

func TestTypesSuite(t *testing.T) {
	suite.Run(t, &TypesSuite{})
}

func (s *TypesSuite) TestNewClusterNotification() {
	r := NewClusterPingRequest("from-me", "to-you")
	s.Require().Len(r.Guid(), 36)
	r.GuidVal = ""
	s.Require().Equal(&ClusterPingRequest{
		ClusterNotification: ClusterNotification{
			MessageType: ClusterMessageTypePing,
			SrcAddr:     "from-me",
			DstAddr:     "to-you",
		},
	}, r)
}

func (s *TypesSuite) TestUnmarshalJSONRequestVote() {
	r := NewClusterPingRequest("from-me", "to-you")
	// Fix GUID for deterministic test
	r.GuidVal = "65db0d7d-8db1-4fa8-bc2a-58fad248507f"

	// Marshal to bytes
	b, err := json.Marshal(r)
	s.Require().NoError(err)
	s.Require().Equal("{\"GuidVal\":\"65db0d7d-8db1-4fa8-bc2a-58fad248507f\",\"MessageType\":255,\"SrcAddr\":\"from-me\",\"DstAddr\":\"to-you\"}", string(b))
}

func (s *TypesSuite) TestUnmarshalJSONNodesRequest() {
	r := NewClusterNodesRequest()
	// Fix GUID for deterministic test
	r.GuidVal = "65db0d7d-8db1-4fa8-bc2a-58fad248507f"

	// Marshal to bytes
	b, err := json.Marshal(r)
	s.Require().NoError(err)
	s.Require().Equal("{\"GuidVal\":\"65db0d7d-8db1-4fa8-bc2a-58fad248507f\",\"MessageType\":252,\"SrcAddr\":\"\",\"DstAddr\":\"\"}", string(b))
}

func (s *TypesSuite) TestClusterNodesNotification() {
	nodes := []ClusterNode{
		{
			Name:   "node1",
			IP:     "192.168.1.1",
			Leader: true,
		},
		{
			Name: "node2",
			IP:   "192.168.1.2",
		},
	}
	cn := NewClusterNodesNotification(nodes, "abc")

	s.Require().Equal(&ClusterNodesNotification{
		GenericNotification: listener.GenericNotification{
			NotifyGuid: "abc",
			NotifyType: ClusterMessageTypeNodesResponse,
		},
		Nodes: nodes,
	}, cn)

	// Guid should be set
	s.Require().Equal("abc", cn.Guid())
}
