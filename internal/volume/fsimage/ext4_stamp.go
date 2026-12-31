package fsimage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"

	"github.com/google/uuid"
)

const (
	Ext4SuperblockOffset = 1024
	Ext4SuperblockSize   = 1024

	ext4MagicOffset             = 0x38
	ext4Magic                   = 0xEF53
	ext4FeatureIncompatOffset   = 0x60
	ext4FeatureIncompatCsumSeed = 0x2000
	ext4FeatureRoCompatOffset   = 0x64
	ext4FeatureRoCompatMetaCsum = 0x0400
	ext4UUIDOffset              = 0x68
	ext4UUIDSize                = 16
	ext4ChecksumOffset          = 0x3FC
)

var ext4CRC32CTable = crc32.MakeTable(crc32.Castagnoli)

// StampUUID overwrites the primary ext4 superblock s_uuid (+0x68) and
// recomputes s_checksum (+0x3FC) in place, then fdatasyncs the file.
//
// The image must have been formatted with metadata_csum and metadata_csum_seed
// so block-group descriptor checksums stay anchored to s_checksum_seed rather
// than s_uuid.
func StampUUID(f *os.File, rawUUID string) error {
	return StampUUIDFromReader(f, f, rawUUID)
}

// StampUUIDFromReader reads and validates the primary ext4 superblock from src,
// writes the updated s_uuid (+0x68) and s_checksum (+0x3FC) into dst, and
// fdatasyncs dst. Passing the read-only seed file as src avoids a read round
// trip against a freshly cloned remote/FUSE temp file.
func StampUUIDFromReader(src io.ReaderAt, dst *os.File, rawUUID string) error {
	if src == nil || dst == nil {
		return fmt.Errorf("ext4 file handle is nil")
	}
	parsed, err := uuid.Parse(rawUUID)
	if err != nil {
		return fmt.Errorf("parse ext4 uuid %q: %w", rawUUID, err)
	}

	var sb [Ext4SuperblockSize]byte
	if _, err := src.ReadAt(sb[:], Ext4SuperblockOffset); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return fmt.Errorf("ext4 image too small for primary superblock: %w", err)
		}
		return fmt.Errorf("read ext4 primary superblock: %w", err)
	}

	if err := validateExt4SuperblockForStamp(sb[:]); err != nil {
		return err
	}

	copy(sb[ext4UUIDOffset:ext4UUIDOffset+ext4UUIDSize], parsed[:])
	// Invert Go's post-XORed CRC32C to match Linux ext4's raw crc32c(~0, sb, 0x3FC).
	csum := ^crc32.Checksum(sb[:ext4ChecksumOffset], ext4CRC32CTable)
	binary.LittleEndian.PutUint32(sb[ext4ChecksumOffset:ext4ChecksumOffset+4], csum)

	if _, err := dst.WriteAt(sb[:], Ext4SuperblockOffset); err != nil {
		return fmt.Errorf("write ext4 primary superblock: %w", err)
	}
	if err := Fdatasync(dst); err != nil {
		return fmt.Errorf("fdatasync ext4 primary superblock: %w", err)
	}
	return nil
}

// StampUUIDFile opens path read-write, stamps rawUUID into its primary ext4
// superblock, and closes the file.
func StampUUIDFile(path, rawUUID string) error {
	f, err := openNoFollow(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	stampErr := StampUUID(f, rawUUID)
	closeErr := f.Close()
	if stampErr != nil {
		return stampErr
	}
	return closeErr
}

// ReadSuperblockUUID reads and validates the primary ext4 superblock magic and
// returns its canonical s_uuid string.
func ReadSuperblockUUID(f *os.File) (string, error) {
	if f == nil {
		return "", fmt.Errorf("ext4 file handle is nil")
	}
	var sb [Ext4SuperblockSize]byte
	if _, err := f.ReadAt(sb[:], Ext4SuperblockOffset); err != nil {
		return "", fmt.Errorf("read ext4 primary superblock: %w", err)
	}
	magic := binary.LittleEndian.Uint16(sb[ext4MagicOffset : ext4MagicOffset+2])
	if magic != ext4Magic {
		return "", fmt.Errorf("invalid ext4 superblock magic 0x%04x (want 0x%04x)", magic, ext4Magic)
	}
	parsed, err := uuid.FromBytes(sb[ext4UUIDOffset : ext4UUIDOffset+ext4UUIDSize])
	if err != nil {
		return "", fmt.Errorf("decode ext4 superblock uuid: %w", err)
	}
	return parsed.String(), nil
}

func validateExt4SuperblockForStamp(sb []byte) error {
	magic := binary.LittleEndian.Uint16(sb[ext4MagicOffset : ext4MagicOffset+2])
	if magic != ext4Magic {
		return fmt.Errorf("invalid ext4 superblock magic 0x%04x (want 0x%04x)", magic, ext4Magic)
	}
	incompat := binary.LittleEndian.Uint32(sb[ext4FeatureIncompatOffset : ext4FeatureIncompatOffset+4])
	if incompat&ext4FeatureIncompatCsumSeed == 0 {
		return fmt.Errorf("ext4 superblock missing EXT4_FEATURE_INCOMPAT_CSUM_SEED (0x%04x)", ext4FeatureIncompatCsumSeed)
	}
	roCompat := binary.LittleEndian.Uint32(sb[ext4FeatureRoCompatOffset : ext4FeatureRoCompatOffset+4])
	if roCompat&ext4FeatureRoCompatMetaCsum == 0 {
		return fmt.Errorf("ext4 superblock missing EXT4_FEATURE_RO_COMPAT_METADATA_CSUM (0x%04x)", ext4FeatureRoCompatMetaCsum)
	}
	return nil
}
