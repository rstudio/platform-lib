package types

// Copyright (C) 2022 by RStudio, PBC

import (
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/stretchr/testify/suite"
)

type TypesSuite struct {
	suite.Suite
}

func TestTypesSuite(t *testing.T) {
	suite.Run(t, &TypesSuite{})
}

func (s *TypesSuite) TestTypes() {
	usage := Usage{
		SizeBytes:       200 * datasize.GB,
		FreeBytes:       20 * datasize.GB,
		UsedBytes:       180 * datasize.GB,
		CalculationTime: time.Minute,
	}

	s.Require().Equal("Size: 200GB; Free: 20GB; Used: 180GB; Time: 1m0s", usage.String())
	s.Require().Equal(datasize.ByteSize(200), usage.ScaleSize(datasize.GB))
	s.Require().Equal(datasize.ByteSize(20), usage.ScaleFree(datasize.GB))
	s.Require().Equal(datasize.ByteSize(180), usage.ScaleUsed(datasize.GB))
}
