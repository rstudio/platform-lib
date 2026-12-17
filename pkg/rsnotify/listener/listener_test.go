package listener

// Copyright (C) 2022 by RStudio, PBC.

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type ListenerSuite struct {
	suite.Suite
}

func TestListenerSuite(t *testing.T) {
	suite.Run(t, &ListenerSuite{})
}
