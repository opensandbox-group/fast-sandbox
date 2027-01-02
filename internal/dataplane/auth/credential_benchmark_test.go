package auth

import (
	"crypto/ed25519"
	"testing"
	"time"
)

func BenchmarkVerifierVerifyExpected(b *testing.B) {
	pub1, priv1, err := ed25519.GenerateKey(nil)
	if err != nil {
		b.Fatal(err)
	}
	pub2, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		b.Fatal(err)
	}
	now := time.Unix(1_700_000_000, 0)
	issuer, err := NewIssuer(priv1, 5*time.Minute, func() time.Time { return now })
	if err != nil {
		b.Fatal(err)
	}
	expected := Claims{
		Namespace:         "default",
		SandboxUID:        "sandbox-uid-001",
		TargetKind:        TargetKindComponent,
		ComponentName:     "execd",
		Protocol:          "HTTP",
		TargetPort:        44772,
		FastletPodUID:     "fastlet-pod-uid-001",
		AssignmentAttempt: 1,
		RouteGeneration:   1,
	}
	token, _, err := issuer.Issue(expected)
	if err != nil {
		b.Fatal(err)
	}

	singleKey, err := NewVerifier(pub1, func() time.Time { return now })
	if err != nil {
		b.Fatal(err)
	}
	multiKey, err := NewVerifierSet([]ed25519.PublicKey{pub2, pub1}, func() time.Time { return now })
	if err != nil {
		b.Fatal(err)
	}

	b.Run("SingleKey", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, verifyErr := singleKey.VerifyExpected(token, expected); verifyErr != nil {
				b.Fatal(verifyErr)
			}
		}
	})
	b.Run("SingleKeyParallel", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, verifyErr := singleKey.VerifyExpected(token, expected); verifyErr != nil {
					b.Fatal(verifyErr)
				}
			}
		})
	})
	b.Run("RotationSecondKey", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, verifyErr := multiKey.VerifyExpected(token, expected); verifyErr != nil {
				b.Fatal(verifyErr)
			}
		}
	})
}
