package listener

// Copyright (C) 2022 by RStudio, PBC.

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/suite"
)

type GenericMatcherSuite struct {
	suite.Suite
}

func TestGenericMatcherSuite(t *testing.T) {
	suite.Run(t, &GenericMatcherSuite{})
}

func (s *GenericMatcherSuite) TestNewMatcher() {
	types := make(map[uint8]interface{})
	m := NewMatcher("test")

	s.Require().Equal(&GenericMatcher{
		field: "test",
		types: types,
	}, m)
}

func (s *GenericMatcherSuite) TestRegister() {
	const testNotificationType = 1
	type TestNotification struct{}
	m := &GenericMatcher{
		field: "test",
		types: make(map[uint8]interface{}),
	}
	m.Register(testNotificationType, TestNotification{})
	s.Require().NotNil(m.types[testNotificationType])
	s.Require().Len(m.types, 1)
}

func (s *GenericMatcherSuite) TestField() {
	const testNotificationType = 1
	const testField = "test"
	type TestNotification struct{}
	m := &GenericMatcher{
		field: testField,
		types: make(map[uint8]interface{}),
	}
	f := m.Field()
	s.Require().Equal(testField, f)
}

func (s *GenericMatcherSuite) TestType() {
	const testNotificationType = 1
	type TestNotification struct{}
	m := &GenericMatcher{
		field: "test",
		types: make(map[uint8]interface{}),
	}
	m.Register(testNotificationType, TestNotification{})
	s.Require().NotNil(m.types[testNotificationType])

	t, err := m.Type(testNotificationType)
	s.Require().NoError(err)
	s.Require().NotNil(t)
}

func (s *GenericMatcherSuite) TestUnknownType() {
	const missingNotificationType = 0
	const testNotificationType = 1
	expectedErr := fmt.Errorf("no matcher type found for %d: %w", missingNotificationType, MissingTypeError)
	type TestNotification struct{}
	m := &GenericMatcher{
		field: "test",
		types: make(map[uint8]interface{}),
	}
	m.Register(testNotificationType, TestNotification{})
	s.Require().NotNil(m.types[testNotificationType])

	t, err := m.Type(missingNotificationType)
	s.Require().Error(err)
	s.Require().Equal(expectedErr, err)
	s.Require().Nil(t)
}
