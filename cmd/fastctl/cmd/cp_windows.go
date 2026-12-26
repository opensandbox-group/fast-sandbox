package cmd

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

var reopenDownloadFile = windows.NewLazySystemDLL("kernel32.dll").NewProc("ReOpenFile")

func (dst *downloadAccess) preserveDACL(out *os.File) error {
	want, err := windows.GetSecurityInfo(windows.Handle(dst.file.Fd()), windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return err
	}
	dst.dacl = want.String()
	if dst.dacl == "" {
		return errors.New("cannot verify destination access control list")
	}
	current, err := windows.GetSecurityInfo(windows.Handle(out.Fd()), windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return err
	}
	if current.String() == dst.dacl {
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

	// A normal file write handle lacks WRITE_DAC. Reopen the same object
	// with the extra rights instead of looking up its path again.
	h, _, callErr := reopenDownloadFile.Call(out.Fd(), windows.READ_CONTROL|windows.WRITE_DAC,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, 0)
	handle := windows.Handle(h)
	if handle == windows.InvalidHandle {
		return callErr
	}
	defer func() { _ = windows.CloseHandle(handle) }()
	if err := windows.SetSecurityInfo(handle, windows.SE_FILE_OBJECT, flags, nil, nil, acl, nil); err != nil {
		return err
	}

	// Inheritance can add entries. Verify the DACL and protection flag as
	// reported by the filesystem before allowing replacement.
	return checkDownloadDACL(handle, dst.dacl)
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
