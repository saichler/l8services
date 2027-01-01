package agent

import (
	"github.com/saichler/l8reflect/go/tests/utils"
	"github.com/saichler/l8types/go/testtypes"
)

// Value is a model instance, as the tests send and receive it.
type Value struct {
	// Type is TestProto, TestSecret or TestDecorated
	Type string `json:"type"`
	// Text is MyString, SecretId or DecoratedId
	Text   string `json:"text"`
	Int    int32  `json:"int"`
	Region string `json:"region"`
	Name   string `json:"name"`
	Count  int32  `json:"count"`
	// Model asks for the l8reflect test instance number Int
	Model bool `json:"model,omitempty"`
	// Of a TestSecret: its plain and its secret fields
	Plain  []string `json:"plain,omitempty"`
	Secret []string `json:"secret,omitempty"`
}

// secretItem is the TestSecret of the secret tests.
func secretItem(id string) *testtypes.TestSecret {
	return &testtypes.TestSecret{SecretId: id, Name: "n", Password: "p",
		Info:    &testtypes.TestSecretSub{SubId: "i", Value: "v", Token: "t"},
		Items:   []*testtypes.TestSecretSub{{SubId: "a", Value: "va", Token: "ta"}},
		ItemMap: map[string]*testtypes.TestSecretSub{"k": {SubId: "k", Value: "vk", Token: "tk"}}}
}

func (this *Value) model() any {
	switch this.Type {
	case "TestSecret":
		if this.Model {
			return secretItem(this.Text)
		}
		return &testtypes.TestSecret{SecretId: this.Text}
	case "TestDecorated":
		return &testtypes.TestDecorated{DecoratedId: this.Text, Region: this.Region,
			Name: this.Name, Count: this.Count}
	}
	if this.Model {
		return utils.CreateTestModelInstance(int(this.Int))
	}
	return &testtypes.TestProto{MyString: this.Text, MyInt32: this.Int}
}

func valueOf(element any) *Value {
	switch item := element.(type) {
	case *testtypes.TestProto:
		return &Value{Type: "TestProto", Text: item.MyString, Int: item.MyInt32}
	case *testtypes.TestDecorated:
		return &Value{Type: "TestDecorated", Text: item.DecoratedId, Region: item.Region,
			Name: item.Name, Count: item.Count}
	case *testtypes.TestSecret:
		result := &Value{Type: "TestSecret", Text: item.SecretId}
		info := item.Info
		if info == nil {
			info = &testtypes.TestSecretSub{}
		}
		first, inMap := &testtypes.TestSecretSub{}, &testtypes.TestSecretSub{}
		if len(item.Items) > 0 {
			first = item.Items[0]
		}
		if sub, ok := item.ItemMap["k"]; ok {
			inMap = sub
		}
		result.Plain = []string{item.Name, info.Value, first.Value, inMap.Value}
		result.Secret = []string{item.Password, info.Token, first.Token, inMap.Token}
		return result
	}
	return nil
}
