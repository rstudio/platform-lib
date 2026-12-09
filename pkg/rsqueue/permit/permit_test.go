package permit

// Copyright (C) 2022 by RStudio, PBC

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type PermitSuite struct {
	suite.Suite
}

func TestPermitSuite(t *testing.T) {
	suite.Run(t, &PermitSuite{})
}
