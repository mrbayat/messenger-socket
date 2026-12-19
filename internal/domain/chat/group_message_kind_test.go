package chat

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestGroupMessageKindIsValid(t *testing.T) {
	tests := []struct {
		name string
		in   GroupMessageKind
		want bool
	}{
		{name: "message", in: KindMessage, want: true},
		{name: "delete", in: KindDelete, want: true},
		{name: "edit", in: KindEdit, want: true},
		{name: "status", in: KindStatus, want: true},
		{name: "empty_invalid", in: GroupMessageKind(""), want: false},
		{name: "zero_invalid", in: GroupMessageKind("0"), want: false},
		{name: "five_invalid", in: GroupMessageKind("5"), want: false},
		{name: "text_invalid", in: GroupMessageKind("text"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.in.IsValid())
		})
	}
}

func TestGroupMessageKindWireConstants(t *testing.T) {
	assert.Equal(t, GroupMessageKind("1"), KindMessage)
	assert.Equal(t, GroupMessageKind("2"), KindDelete)
	assert.Equal(t, GroupMessageKind("3"), KindEdit)
	assert.Equal(t, GroupMessageKind("4"), KindStatus)
}
