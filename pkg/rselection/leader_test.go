package rselection

// Copyright (C) 2022 by RStudio, PBC

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type LeaderSuite struct {
	suite.Suite
}

func TestLeaderSuite(t *testing.T) {
	suite.Run(t, &LeaderSuite{})
}
