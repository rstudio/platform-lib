package queue

// Copyright (C) 2022 by RStudio, PBC

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type QueueSuite struct {
	suite.Suite
}

func TestQueueSuite(t *testing.T) {
	suite.Run(t, &QueueSuite{})
}

type TypesSuite struct {
	suite.Suite
}

func TestTypesSuite(t *testing.T) {
	suite.Run(t, &TypesSuite{})
}

func (s *TypesSuite) TestNewQueuePermitExtendNotification() {
	r := NewQueuePermitExtendNotification(456, 8)
	s.Require().Len(r.Guid(), 36)
	r.GuidVal = ""
	s.Require().Equal(&QueuePermitExtendNotification{
		GuidVal:     "",
		PermitID:    456,
		MessageType: uint8(8),
	}, r)
	s.Require().Equal("", r.Guid())
	s.Require().Equal(uint8(8), r.Type())
}
