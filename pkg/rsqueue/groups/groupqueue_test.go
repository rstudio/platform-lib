package groups

// Copyright (C) 2022 by RStudio, PBC

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type GroupQueueSuite struct {
	suite.Suite
}

func TestGroupQueueSuite(t *testing.T) {
	suite.Run(t, &GroupQueueSuite{})
}
