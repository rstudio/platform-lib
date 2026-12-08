package metrics

// Copyright (C) 2022 by RStudio, PBC

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type CarrierSuite struct {
	suite.Suite
}

func TestCarrierSuite(t *testing.T) {
	suite.Run(t, &CarrierSuite{})
}
