package cmd

import (
	"bytes"
	"encoding/binary"
	"errors"
	"unsafe"

	"golang.org/x/sys/unix"
)

const aclReferenceSize = 8 // attrreference_t contains a relative offset and length.

// x/sys exposes the Darwin attribute layout but only wraps path-based
// setattrlist. Keep both operations on the already verified descriptors.
func downloadSecurityAttr(fd int, trap uintptr, buf []byte, options uintptr) error {
	attrs := unix.Attrlist{Bitmapcount: unix.ATTR_BIT_MAP_COUNT, Commonattr: unix.ATTR_CMN_EXTENDED_SECURITY}
	_, _, errno := unix.Syscall6(trap, uintptr(fd), uintptr(unsafe.Pointer(&attrs)),
		uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)), options, 0)
	if errno != 0 {
		return errno
	}
	return nil
}

func readDownloadACL(fd int) ([]byte, error) {
	// Darwin fits ACL_MAX_ENTRIES (128 entries) in one 4 KiB buffer.
	buf := make([]byte, 4096)
	if err := downloadSecurityAttr(fd, unix.SYS_FGETATTRLIST, buf, unix.FSOPT_REPORT_FULLSIZE); err != nil {
		return nil, err
	}
	// A length word followed by one attrreference_t and its kauth_filesec.
	// fsetattrlist takes the same buffer without the leading length word.
	size := int(binary.NativeEndian.Uint32(buf))
	offset := binary.NativeEndian.Uint32(buf[4:])
	length := int(binary.NativeEndian.Uint32(buf[8:]))
	if size > len(buf) || offset != aclReferenceSize || size != 4+aclReferenceSize+length {
		return nil, errors.New("invalid or truncated download ACL")
	}
	return buf[4:size], nil
}

func preserveDownloadAccessACL(staged, destination int) error {
	want, err := readDownloadACL(destination)
	if err != nil {
		return err
	}
	got, err := readDownloadACL(staged)
	if err != nil || bytes.Equal(got, want) {
		return err
	}
	acl := want
	if len(want) == aclReferenceSize {
		// Remove a staging-only inherited ACL. Darwin requires an explicit
		// kauth_filesec with KAUTH_FILESEC_NOACL instead of an empty attribute.
		const entryCountOffset = 4 + 2*16       // magic, owner UUID, group UUID
		const headerSize = entryCountOffset + 8 // entry count and flags
		acl = make([]byte, aclReferenceSize+headerSize)
		binary.NativeEndian.PutUint32(acl, aclReferenceSize)
		binary.NativeEndian.PutUint32(acl[4:], headerSize)
		header := acl[aclReferenceSize:]
		binary.NativeEndian.PutUint32(header, 0x012cc16d) // KAUTH_FILESEC_MAGIC
		binary.NativeEndian.PutUint32(header[entryCountOffset:], ^uint32(0))
	}
	if err := downloadSecurityAttr(staged, unix.SYS_FSETATTRLIST, acl, 0); err != nil {
		return err
	}
	got, err = readDownloadACL(staged)
	if err != nil {
		return err
	}
	if !bytes.Equal(got, want) {
		return errors.New("download ACL does not match destination")
	}
	return nil
}
