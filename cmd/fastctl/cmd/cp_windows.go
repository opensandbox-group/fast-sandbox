package cmd

import (
	"crypto/rand"
	"errors"
	"os"
	"unsafe"

	"golang.org/x/sys/windows"
)

func (dst *downloadAccess) createStage(dir *os.Root, name string) (*os.File, error) {
	user, err := windows.GetCurrentThreadEffectiveToken().GetTokenUser()
	if err != nil {
		return nil, err
	}
	sd, err := windows.SecurityDescriptorFromString("D:P(A;;FA;;;" + user.User.Sid.String() + ")")
	if err != nil {
		return nil, err
	}
	dst.private = sd.String()
	if dst.private == "" {
		return nil, errors.New("cannot establish private download access")
	}
	return createDownloadChild(dir, name, sd)
}

// Create relative to the pinned destination directory. A
// post-create DACL change cannot revoke handles that were already opened.
func createDownloadChild(dir *os.Root, name string, sd *windows.SECURITY_DESCRIPTOR) (*os.File, error) {
	parent, err := dir.Open(".")
	if err != nil {
		return nil, err
	}
	defer parent.Close()
	root := windows.Handle(parent.Fd())
	var flags uint32
	if err := windows.GetVolumeInformationByHandle(root, nil, 0, nil, nil, &flags, nil, 0); err != nil {
		return nil, err
	}
	if flags&windows.FILE_PERSISTENT_ACLS == 0 {
		return nil, errors.New("download volume does not support persistent ACLs")
	}
	child, err := windows.NewNTUnicodeString(name)
	if err != nil {
		return nil, err
	}
	attrs := windows.OBJECT_ATTRIBUTES{
		RootDirectory:      root,
		ObjectName:         child,
		Attributes:         windows.OBJ_CASE_INSENSITIVE,
		SecurityDescriptor: sd,
	}
	attrs.Length = uint32(unsafe.Sizeof(attrs))
	access := uint32(windows.FILE_GENERIC_WRITE | windows.FILE_READ_ATTRIBUTES)
	options := uint32(windows.FILE_NON_DIRECTORY_FILE | windows.FILE_OPEN_REPARSE_POINT | windows.FILE_SYNCHRONOUS_IO_NONALERT)
	if sd == nil {
		// Only the empty inheritance template uses the parent's default DACL.
		access |= windows.DELETE
		options |= windows.FILE_DELETE_ON_CLOSE
	} else {
		access |= windows.WRITE_DAC
	}
	// Deny sharing until the complete file has its verified final DACL.
	var handle windows.Handle
	if err := windows.NtCreateFile(&handle, access, &attrs, &windows.IO_STATUS_BLOCK{}, nil,
		windows.FILE_ATTRIBUTE_NORMAL, 0, windows.FILE_CREATE, options, 0, 0); err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(handle), name), nil
}

func (dst *downloadAccess) checkStage(out *os.File) error {
	return checkDownloadDACL(windows.Handle(out.Fd()), dst.private)
}

func (dst *downloadAccess) snapshotDACL() error {
	want, err := windows.GetSecurityInfo(windows.Handle(dst.file.Fd()), windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return err
	}
	dst.dacl = want.String()
	if dst.dacl == "" {
		return errors.New("cannot verify destination access control list")
	}
	return nil
}

func (dst *downloadAccess) finishStage(dir *os.Root, out *os.File) error {
	if err := dst.checkStage(out); err != nil {
		return err
	}
	source := dst.file
	if source == nil {
		// Let Windows compute the exact direct-child ACL, including entries
		// that propagate for only one generation. Never write to this file.
		template, err := createDownloadChild(dir, ".fastctl-cp-"+rand.Text(), nil)
		if err != nil {
			return err
		}
		defer template.Close()
		source = template
	}
	want, err := windows.GetSecurityInfo(windows.Handle(source.Fd()), windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return err
	}
	expected := want.String()
	if expected == "" || (dst.file != nil && expected != dst.dacl) {
		return errors.New("download access control list changed or could not be verified")
	}
	if expected == dst.private {
		return nil
	}
	acl, _, err := want.DACL()
	if err != nil {
		return err
	}
	control, _, err := want.Control()
	if err != nil {
		return err
	}
	flags := windows.SECURITY_INFORMATION(windows.DACL_SECURITY_INFORMATION | windows.UNPROTECTED_DACL_SECURITY_INFORMATION)
	if control&windows.SE_DACL_PROTECTED != 0 {
		flags = windows.DACL_SECURITY_INFORMATION | windows.PROTECTED_DACL_SECURITY_INFORMATION
	}

	handle := windows.Handle(out.Fd())
	if err := windows.SetSecurityInfo(handle, windows.SE_FILE_OBJECT, flags, nil, nil, acl, nil); err != nil {
		return err
	}

	// Inheritance can add entries. Verify the DACL and protection flag as
	// reported by the filesystem before allowing replacement.
	return checkDownloadDACL(handle, expected)
}

func (dst *downloadAccess) verifyDACL() error {
	return checkDownloadDACL(windows.Handle(dst.file.Fd()), dst.dacl)
}

func checkDownloadDACL(handle windows.Handle, expected string) error {
	got, err := windows.GetSecurityInfo(handle, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return err
	}
	if expected == "" || got.String() != expected {
		return errors.New("download access control list changed or could not be verified")
	}
	return nil
}
