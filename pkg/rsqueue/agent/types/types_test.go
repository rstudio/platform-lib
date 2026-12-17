package agenttypes

// Copyright (C) 2022 by RStudio, PBC

import (
	"testing"

	"github.com/stretchr/testify/suite"

	"github.com/rstudio/platform-lib/v4/pkg/rsnotify/listener"
)

type AgentTypesSuite struct {
	suite.Suite
}

func TestAgentTypesSuite(t *testing.T) {
	suite.Run(t, &AgentTypesSuite{})
}

func (s *AgentTypesSuite) TestWorkCompleteNotification() {
	cn := NewWorkCompleteNotification("some_address", 10)
	// Guid should be set
	s.Require().NotEqual("", cn.Guid())
	cn.NotifyGuid = ""
	s.Require().Equal(&WorkCompleteNotification{
		GenericNotification: listener.GenericNotification{
			NotifyType: uint8(10),
		},

		Address: "some_address",
	}, cn)
}
