package queue

// Copyright (C) 2022 by RStudio, PBC

import (
	"context"
	"testing"

	"github.com/stretchr/testify/suite"
)

type WorkSuite struct {
	suite.Suite
}

func TestWorkSuite(t *testing.T) {
	suite.Run(t, &WorkSuite{})
}

func (s *WorkSuite) TestNewRecursionContext() {
	recurse := func(run func()) {}
	ctx := context.Background()
	ctx = ContextWithRecursion(ctx, 4, recurse)
	val := ctx.Value(CtxRecurse)
	s.Require().NotNil(val)
	r, ok := val.(*CtxRecurseData)
	s.Require().True(ok)
	s.Require().IsType(&CtxRecurseData{}, r)
	s.Require().NotNil(r.Recurse)
	s.Require().Equal(uint64(4), r.WorkType)
}

func (s *WorkSuite) TestNewRecursionAllowedContext() {
	ctx := context.Background()
	val := ctx.Value(CtxAllowsRecursion)
	s.Require().Nil(val)

	ctx = ContextWithExpectedRecursion(ctx)
	val = ctx.Value(CtxAllowsRecursion)
	s.Require().NotNil(val)
	bVal, ok := val.(bool)
	s.Require().True(ok)
	s.Require().True(bVal)
}

func (s *WorkSuite) TestNewRecurser() {
	r := NewOptionalRecurser(OptionalRecurserConfig{FatalRecurseCheck: true})
	s.Equal(&OptionalRecurser{
		fatalRecurseCheck: true,
	}, r)
}

type worker struct {
	done     bool
	recursed bool
}

func (w *worker) work() {
	w.done = true
}

func (w *worker) recurse(run func()) {
	run()
	w.recursed = true
}

func (s *WorkSuite) TestOptionallyRecurse() {
	w := &worker{}
	r := &OptionalRecurser{}
	ctx := context.Background()
	r.OptionallyRecurse(ctx, w.work)
	s.Require().True(w.done)
	s.Require().False(w.recursed)

	w = &worker{}
	ctx = ContextWithRecursion(ctx, 4, w.recurse)
	r.OptionallyRecurse(ctx, w.work)
	s.Require().True(w.done)
	s.Require().True(w.recursed)

	ctx = ContextWithRecursion(ctx, 5, w.recurse)
	r.OptionallyRecurse(ctx, w.work)
	s.Require().True(w.done)
	s.Require().True(w.recursed)
}
