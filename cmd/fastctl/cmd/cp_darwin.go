package cmd

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"unsafe"

	"golang.org/x/sys/unix"
)

const aclReferenceSize = 8 // attrreference_t contains a relative offset and length.

func publishNewDownload(dir, parent int, name string) error {
	return unix.RenameatxNp(dir, stagedName, parent, name, unix.RENAME_EXCL)
}

func secureDownloadDir(dir int) error {
	// Mode 0700 alone does not restrict inherited extended ACL grants.
	// Remove them before the staged file exists.
	return setDownloadACL(dir, nil)
}

func inheritDownloadAccess(parent, staged int) error {
	// A search-only parent may disallow reading its ACL. Only skip the
	// direct inheritance check when we know there are no entries.
	if acl, err := readDownloadACL(parent); err == nil && len(acl) == 0 {
		return nil
	}
	// Let Darwin apply one-generation inheritance to an empty direct child.
	// Only its ACL is copied. All content stays in the private directory.
	name := ".fastctl-cp-" + rand.Text()
	fd, err := unix.Openat(parent, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC, 0o666)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	var file unix.Stat_t
	if err := unix.Fstat(fd, &file); err != nil {
		return err
	}
	if !sameDownloadEntry(parent, name, &file) {
		return errors.New("download ACL template changed")
	}
	if err := unix.Unlinkat(parent, name, 0); err != nil {
		return err
	}
	return preserveDownloadAccessACL(staged, fd)
}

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
	if length == 0 {
		return nil, nil
	}
	return buf[4:size], nil
}

func preserveDownloadAccessACL(staged, destination int) error {
	want, err := readDownloadACL(destination)
	if err != nil {
		return err
	}
	return setDownloadACL(staged, want)
}

func setDownloadACL(staged int, want []byte) error {
	got, err := readDownloadACL(staged)
	if err != nil || bytes.Equal(got, want) {
		return err
	}
	acl := want
	if len(want) == 0 {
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
