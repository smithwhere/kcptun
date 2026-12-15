// The MIT License (MIT)
//
// # Copyright (c) 2016 xtaci
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package std

import (
	"crypto/pbkdf2"
	"crypto/sha1"
	"fmt"
	"strings"

	kcp "github.com/smithwhere/kcptun/internal/kcp"
)

// cryptMethod maps cipher names to their constructor functions and required key sizes.
type cryptMethod struct {
	keySize int // required key size (0 means use full key)
	build   func(key []byte) (kcp.BlockCrypt, error)
}

// cryptMethods is a lookup table for supported encryption methods.
// Using a map simplifies the code and makes adding new ciphers easier.
var cryptMethods = map[string]cryptMethod{
	"aes":         {32, kcp.NewAESBlockCrypt},
	"null":        {0, func(key []byte) (kcp.BlockCrypt, error) { return nil, nil }},
	"sm4":         {16, kcp.NewSM4BlockCrypt},
	"tea":         {16, kcp.NewTEABlockCrypt},
	"xor":         {0, kcp.NewSimpleXORBlockCrypt},
	"none":        {0, kcp.NewNoneBlockCrypt},
	"aes-128":     {16, kcp.NewAESBlockCrypt},
	"aes-192":     {24, kcp.NewAESBlockCrypt},
	"blowfish":    {0, kcp.NewBlowfishBlockCrypt},
	"twofish":     {0, kcp.NewTwofishBlockCrypt},
	"cast5":       {16, kcp.NewCast5BlockCrypt},
	"3des":        {24, kcp.NewTripleDESBlockCrypt},
	"xtea":        {16, kcp.NewXTEABlockCrypt},
	"salsa20":     {0, kcp.NewSalsa20BlockCrypt},
	"aes-128-gcm": {16, kcp.NewAESGCMCrypt},
}

// SelectBlockCrypt builds exactly the requested cipher. Only an explicit
// "null" may yield a nil cipher without an error.
func SelectBlockCrypt(method string, pass []byte) (kcp.BlockCrypt, error) {
	m, ok := cryptMethods[method]
	if !ok {
		return nil, fmt.Errorf("unknown crypt setting %q", method)
	}
	if m.keySize > 0 {
		if len(pass) < m.keySize {
			return nil, fmt.Errorf("derived key too short for %s", method)
		}
		pass = pass[:m.keySize]
	}
	return m.build(pass)
}

// DeriveBlock preserves the historical wire format. Use the standard library
// API so an incompatible crypto policy returns an error before listening.
func (c *BaseConfig) DeriveBlock() (kcp.BlockCrypt, error) {
	switch strings.ToLower(strings.TrimSpace(c.Key)) {
	case "", "it's a secrect", "password":
		return nil, fmt.Errorf("key: set a private pre-shared key on both endpoints (KCPTUN_KEY, --key or JSON key). Empty, default and example keys are rejected")
	}
	pass, err := pbkdf2.Key(sha1.New, c.Key, []byte("kcp-go"), 4096, 32)
	if err != nil {
		return nil, fmt.Errorf("kcptun key derivation is incompatible with the active crypto policy: %w", err)
	}
	return SelectBlockCrypt(c.Crypt, pass)
}
