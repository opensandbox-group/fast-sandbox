package cmd

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

var reopenDownloadFile = windows.NewLazySystemDLL("kernel32.dll").NewProc("ReOpenFile")

func preserveDownloadDACL(out, existing *os.File) error {
	want, err := windows.GetSecurityInfo(windows.Handle(existing.Fd()), windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return err
	}
	expected := want.String()
	if expected == "" {
		return errors.New("cannot verify destination access control list")
	}
	current, err := windows.GetSecurityInfo(windows.Handle(out.Fd()), windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return err
	}
	if current.String() == expected {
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
	got, err := windows.GetSecurityInfo(handle, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return err
	}
	if got.String() != expected {
		return errors.New("download access control list does not match destination")
	}
	return nil
}
