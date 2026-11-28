package core

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/mldsa"
	"crypto/mlkem"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
)

const (
	// ParamMLKEM768 is the default production encapsulation parameter set (FIPS 203).
	ParamMLKEM768 = "ML-KEM-768"
	// ParamMLKEM1024 is the larger production encapsulation parameter set (FIPS 203).
	ParamMLKEM1024 = "ML-KEM-1024"
	// ParamMLDSA65 is the production signature parameter set (FIPS 204).
	ParamMLDSA65 = "ML-DSA-65"

	argsInfo = "cleat-job-args-v1"
	sigCtx   = "cleat-job-v1"
)

// KEMKey is an ML-KEM decapsulation key used to seal and open job arguments.
// Bytes returns the secret seed. Store it outside the process and pass it to
// LoadKEMKey to open jobs after a restart.
type KEMKey struct {
	ID          string
	Param       string
	seed        []byte
	encapsulate func() (shared, ciphertext []byte)
	decapsulate func([]byte) ([]byte, error)
}

// NewKEMKey768 generates an ML-KEM-768 decapsulation key.
func NewKEMKey768(id string) (*KEMKey, error) {
	if id == "" {
		return nil, errors.New("cleat: KEM key id is required")
	}
	dk, err := mlkem.GenerateKey768()
	if err != nil {
		return nil, fmt.Errorf("cleat: generate ML-KEM-768 key: %w", err)
	}
	return kemKey768(id, dk), nil
}

// NewKEMKey1024 generates an ML-KEM-1024 decapsulation key.
func NewKEMKey1024(id string) (*KEMKey, error) {
	if id == "" {
		return nil, errors.New("cleat: KEM key id is required")
	}
	dk, err := mlkem.GenerateKey1024()
	if err != nil {
		return nil, fmt.Errorf("cleat: generate ML-KEM-1024 key: %w", err)
	}
	return kemKey1024(id, dk), nil
}

// LoadKEMKey rebuilds a decapsulation key from the seed returned by Bytes.
// param is ParamMLKEM768 or ParamMLKEM1024.
func LoadKEMKey(id, param string, seed []byte) (*KEMKey, error) {
	if id == "" {
		return nil, errors.New("cleat: KEM key id is required")
	}
	seed = append([]byte(nil), seed...)
	switch param {
	case ParamMLKEM768:
		dk, err := mlkem.NewDecapsulationKey768(seed)
		if err != nil {
			return nil, fmt.Errorf("cleat: load ML-KEM-768 key: %w", err)
		}
		return kemKey768(id, dk), nil
	case ParamMLKEM1024:
		dk, err := mlkem.NewDecapsulationKey1024(seed)
		if err != nil {
			return nil, fmt.Errorf("cleat: load ML-KEM-1024 key: %w", err)
		}
		return kemKey1024(id, dk), nil
	default:
		return nil, fmt.Errorf("cleat: unknown KEM parameter %q", param)
	}
}

// Bytes returns a copy of the secret seed. The caller must store it as a secret.
func (k *KEMKey) Bytes() ([]byte, error) {
	if k == nil || len(k.seed) == 0 {
		return nil, errors.New("cleat: KEM key has no seed")
	}
	return append([]byte(nil), k.seed...), nil
}

func kemKey768(id string, dk *mlkem.DecapsulationKey768) *KEMKey {
	return &KEMKey{
		ID:          id,
		Param:       ParamMLKEM768,
		seed:        append([]byte(nil), dk.Bytes()...),
		encapsulate: func() ([]byte, []byte) { return dk.EncapsulationKey().Encapsulate() },
		decapsulate: dk.Decapsulate,
	}
}

func kemKey1024(id string, dk *mlkem.DecapsulationKey1024) *KEMKey {
	return &KEMKey{
		ID:          id,
		Param:       ParamMLKEM1024,
		seed:        append([]byte(nil), dk.Bytes()...),
		encapsulate: func() ([]byte, []byte) { return dk.EncapsulationKey().Encapsulate() },
		decapsulate: dk.Decapsulate,
	}
}

// Signer is an ML-DSA-65 key that signs stored jobs.
// Bytes returns the secret seed. Store it outside the process and pass it to
// LoadSigner to verify jobs after a restart.
type Signer struct {
	ID   string
	seed []byte
	key  *mldsa.PrivateKey
	pub  *mldsa.PublicKey
}

// NewSigner generates an ML-DSA-65 signing key.
func NewSigner(id string) (*Signer, error) {
	if id == "" {
		return nil, errors.New("cleat: signer id is required")
	}
	sk, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		return nil, fmt.Errorf("cleat: generate ML-DSA-65 key: %w", err)
	}
	return signerFrom(id, sk), nil
}

// LoadSigner rebuilds an ML-DSA-65 key from the seed returned by Bytes.
func LoadSigner(id string, seed []byte) (*Signer, error) {
	if id == "" {
		return nil, errors.New("cleat: signer id is required")
	}
	sk, err := mldsa.NewPrivateKey(mldsa.MLDSA65(), append([]byte(nil), seed...))
	if err != nil {
		return nil, fmt.Errorf("cleat: load ML-DSA-65 key: %w", err)
	}
	return signerFrom(id, sk), nil
}

// Bytes returns a copy of the secret seed. The caller must store it as a secret.
func (s *Signer) Bytes() ([]byte, error) {
	if s == nil || len(s.seed) == 0 {
		return nil, errors.New("cleat: signer has no seed")
	}
	return append([]byte(nil), s.seed...), nil
}

func signerFrom(id string, sk *mldsa.PrivateKey) *Signer {
	return &Signer{
		ID:   id,
		seed: append([]byte(nil), sk.Bytes()...),
		key:  sk,
		pub:  sk.PublicKey(),
	}
}

func (s *Signer) sign(msg []byte) ([]byte, error) {
	sig, err := s.key.Sign(rand.Reader, msg, &mldsa.Options{Context: sigCtx})
	if err != nil {
		return nil, fmt.Errorf("cleat: sign job: %w", err)
	}
	return sig, nil
}

func (s *Signer) verify(msg, sig []byte) error {
	if err := mldsa.Verify(s.pub, msg, sig, &mldsa.Options{Context: sigCtx}); err != nil {
		return fmt.Errorf("cleat: verify job: %w", err)
	}
	return nil
}

type envelope struct {
	param      string
	keyID      string
	kem        []byte
	nonce      []byte
	ciphertext []byte
}

func sealArgs(key *KEMKey, plaintext []byte) (envelope, error) {
	shared, kemCT := key.encapsulate()
	aesKey, err := hkdf.Key(sha256.New, shared, nil, argsInfo, 32)
	if err != nil {
		return envelope{}, fmt.Errorf("cleat: derive data key: %w", err)
	}
	block, err := aes.NewCipher(aesKey)
	if err != nil {
		return envelope{}, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return envelope{}, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return envelope{}, err
	}
	return envelope{
		param:      key.Param,
		keyID:      key.ID,
		kem:        kemCT,
		nonce:      nonce,
		ciphertext: gcm.Seal(nil, nonce, plaintext, nil),
	}, nil
}

func openArgs(key *KEMKey, env envelope) ([]byte, error) {
	if key.Param != env.param {
		return nil, fmt.Errorf("cleat: KEM parameter mismatch")
	}
	shared, err := key.decapsulate(env.kem)
	if err != nil {
		return nil, fmt.Errorf("cleat: decapsulate data key: %w", err)
	}
	aesKey, err := hkdf.Key(sha256.New, shared, nil, argsInfo, 32)
	if err != nil {
		return nil, fmt.Errorf("cleat: derive data key: %w", err)
	}
	block, err := aes.NewCipher(aesKey)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	plain, err := gcm.Open(nil, env.nonce, env.ciphertext, nil)
	if err != nil {
		return nil, fmt.Errorf("cleat: open arguments: %w", err)
	}
	return plain, nil
}
