package listenerfactory

// Copyright (C) 2022 by RStudio, PBC.

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type ListenerFactorySuite struct {
	suite.Suite
}

func TestListenerFactorySuite(t *testing.T) {
	suite.Run(t, &ListenerFactorySuite{})
}
