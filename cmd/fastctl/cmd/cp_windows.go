package cmd

import (
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

type downloadRoot struct {
	handle windows.Handle
}

const downloadShare = windows.FILE_SHARE_READ | windows.FILE_SHARE_WRITE | windows.FILE_SHARE_DELETE

var freeDownloadPath = windows.NewLazySystemDLL("ntdll.dll").NewProc("RtlFreeUnicodeString")

func openDownloadRoot(parent string) (*downloadRoot, error) {
	path, err := windows.UTF16PtrFromString(parent)
	if err != nil {
		return nil, err
	}
	var nt windows.NTUnicodeString
	if err := windows.RtlDosPathNameToNtPathName(path, &nt, nil, nil); err != nil {
		return nil, err
	}
	defer func() { _, _, _ = freeDownloadPath.Call(uintptr(unsafe.Pointer(&nt))) }()

	// GENERIC_READ on a directory includes FILE_LIST_DIRECTORY. Keep one
	// traversal handle for all relative operations, including publication.
	attrs := windows.OBJECT_ATTRIBUTES{ObjectName: &nt, Attributes: windows.OBJ_CASE_INSENSITIVE}
	attrs.Length = uint32(unsafe.Sizeof(attrs))
	var h windows.Handle
	err = windows.NtCreateFile(&h, windows.FILE_TRAVERSE|windows.FILE_READ_ATTRIBUTES, &attrs,
		&windows.IO_STATUS_BLOCK{}, nil, 0, downloadShare, windows.FILE_OPEN, windows.FILE_DIRECTORY_FILE, 0, 0)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: parent, Err: err}
	}
	return &downloadRoot{handle: h}, nil
}

func (root *downloadRoot) Close() error {
	return windows.CloseHandle(root.handle)
}

func (root *downloadRoot) stage(download io.Reader, temp, name string, info os.FileInfo) error {
	return writeStagedDownload(download, root, root, temp, name, info)
}

func (root *downloadRoot) attributes(name string) (*windows.OBJECT_ATTRIBUTES, error) {
	// Native relative calls must receive a single local filename.
	if !filepath.IsLocal(name) || filepath.Base(name) != name || strings.TrimRight(name, ". ") != name {
		return nil, os.ErrInvalid
	}
	child, err := windows.NewNTUnicodeString(name)
	if err != nil {
		return nil, err
	}
	attrs := &windows.OBJECT_ATTRIBUTES{
		RootDirectory: root.handle,
		ObjectName:    child,
		Attributes:    windows.OBJ_CASE_INSENSITIVE,
	}
	attrs.Length = uint32(unsafe.Sizeof(*attrs))
	return attrs, nil
}

func (root *downloadRoot) openChild(name string, access uint32) (*os.File, error) {
	attrs, err := root.attributes(name)
	if err != nil {
		return nil, err
	}
	var h windows.Handle
	err = windows.NtCreateFile(&h, access|windows.FILE_READ_ATTRIBUTES|windows.SYNCHRONIZE,
		attrs, &windows.IO_STATUS_BLOCK{}, nil, 0, downloadShare, windows.FILE_OPEN,
		windows.FILE_OPEN_REPARSE_POINT|windows.FILE_SYNCHRONOUS_IO_NONALERT, 0, 0)
	if errors.Is(err, windows.STATUS_OBJECT_NAME_NOT_FOUND) {
		return nil, os.ErrNotExist
	}
	if err != nil {
		return nil, err
	}
	// Check the pinned target on both the initial lookup and the final
	// identity check. A matching DACL cannot reproduce EFS key protection.
	if err := checkDownloadEncryption(h, windows.GetFileInformationByHandle); err != nil {
		_ = windows.CloseHandle(h)
		return nil, err
	}
	return os.NewFile(uintptr(h), name), nil
}

func checkDownloadEncryption(h windows.Handle, query func(windows.Handle, *windows.ByHandleFileInformation) error) error {
	var info windows.ByHandleFileInformation
	if err := query(h, &info); err != nil {
		return err
	}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_ENCRYPTED != 0 {
		return errors.New("cannot preserve EFS encryption on the download destination")
	}
	return nil
}

func (root *downloadRoot) Lstat(name string) (os.FileInfo, error) {
	f, err := root.openChild(name, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return f.Stat()
}

func (root *downloadRoot) openTarget(name string) (*os.File, error) {
	return root.openChild(name, windows.FILE_GENERIC_WRITE)
}

func (stage *downloadStage) discard() {
	// Delete only the private object held by the creation handle.
	remove := byte(1)
	if err := windows.NtSetInformationFile(windows.Handle(stage.out.Fd()), &windows.IO_STATUS_BLOCK{},
		&remove, 1, windows.FileDispositionInformation); err != nil {
		_ = stage.out.Truncate(0)
	}
}

func (dst *downloadAccess) publish(root *downloadRoot, stage *downloadStage, name string, info os.FileInfo) error {
	// FILE_RENAME_INFORMATION has a variable-length UTF-16 filename.
	var rename struct {
		replace bool
		parent  windows.Handle
		length  uint32
		name    [windows.MAX_PATH]uint16
	}
	leaf, err := windows.UTF16FromString(name)
	if err != nil || len(leaf) > len(rename.name) {
		return os.ErrInvalid
	}
	rename.replace = info != nil
	rename.parent = root.handle
	rename.length = uint32(2 * (len(leaf) - 1))
	copy(rename.name[:], leaf)
	if err := stage.out.Sync(); err != nil {
		return err
	}
	if err := dst.recheck(root, name, info); err != nil {
		return err
	}
	// Keep the exclusive staging handle open. No path lookup of the staged
	// name is needed, and new downloads never replace a concurrent creation.
	return windows.NtSetInformationFile(windows.Handle(stage.out.Fd()), &windows.IO_STATUS_BLOCK{},
		(*byte)(unsafe.Pointer(&rename)), uint32(unsafe.Sizeof(rename)), windows.FileRenameInformation)
}

func (dst *downloadAccess) createStage(dir *downloadRoot, name string) (*os.File, error) {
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
func createDownloadChild(dir *downloadRoot, name string, sd *windows.SECURITY_DESCRIPTOR) (*os.File, error) {
	var flags uint32
	if err := windows.GetVolumeInformationByHandle(dir.handle, nil, 0, nil, nil, &flags, nil, 0); err != nil {
		return nil, err
	}
	if flags&windows.FILE_PERSISTENT_ACLS == 0 {
		return nil, errors.New("download volume does not support persistent ACLs")
	}
	attrs, err := dir.attributes(name)
	if err != nil {
		return nil, err
	}
	attrs.SecurityDescriptor = sd
	access := uint32(windows.FILE_GENERIC_WRITE | windows.FILE_READ_ATTRIBUTES | windows.DELETE)
	options := uint32(windows.FILE_NON_DIRECTORY_FILE | windows.FILE_OPEN_REPARSE_POINT | windows.FILE_SYNCHRONOUS_IO_NONALERT)
	if sd == nil {
		// Only the empty inheritance template uses the parent's default DACL.
		options |= windows.FILE_DELETE_ON_CLOSE
	} else {
		access |= windows.WRITE_DAC
	}
	// Deny sharing until the complete file has its verified final DACL.
	var handle windows.Handle
	if err := windows.NtCreateFile(&handle, access, attrs, &windows.IO_STATUS_BLOCK{}, nil,
		windows.FILE_ATTRIBUTE_NORMAL, 0, windows.FILE_CREATE, options, 0, 0); err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(handle), name), nil
}

func (dst *downloadAccess) checkStage(out *os.File) error {
	return checkDownloadAccess(windows.Handle(out.Fd()), dst.private, windows.DACL_SECURITY_INFORMATION)
}

// OWNER RIGHTS entries apply to the file owner, even when the DACL is identical.
const downloadSecurity = windows.OWNER_SECURITY_INFORMATION | windows.DACL_SECURITY_INFORMATION

func checkDownloadOwner(source, staged *windows.SECURITY_DESCRIPTOR) error {
	owner, _, err := source.Owner()
	if err != nil {
		return err
	}
	actual, _, err := staged.Owner()
	if err != nil {
		return err
	}
	if owner == nil || actual == nil || !owner.IsValid() || !actual.IsValid() || !owner.Equals(actual) {
		return errors.New("cannot preserve the download destination owner")
	}
	return nil
}

func (dst *downloadAccess) snapshotDACL() error {
	want, err := windows.GetSecurityInfo(windows.Handle(dst.file.Fd()), windows.SE_FILE_OBJECT, downloadSecurity)
	if err != nil {
		return err
	}
	dst.dacl = want.String()
	if dst.dacl == "" {
		return errors.New("cannot verify destination access control list")
	}
	return nil
}

func (dst *downloadAccess) finishStage(dir *downloadRoot, out *os.File) error {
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
	want, err := windows.GetSecurityInfo(windows.Handle(source.Fd()), windows.SE_FILE_OBJECT, downloadSecurity)
	if err != nil {
		return err
	}
	expected := want.String()
	if expected == "" || (dst.file != nil && expected != dst.dacl) {
		return errors.New("download access control list changed or could not be verified")
	}
	handle := windows.Handle(out.Fd())
	staged, err := windows.GetSecurityInfo(handle, windows.SE_FILE_OBJECT, downloadSecurity)
	if err != nil {
		return err
	}
	if err := checkDownloadOwner(want, staged); err != nil {
		return err
	}
	if expected == staged.String() {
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

	if err := windows.SetSecurityInfo(handle, windows.SE_FILE_OBJECT, flags, nil, nil, acl, nil); err != nil {
		return err
	}

	// Inheritance can add entries. Verify the DACL and protection flag as
	// reported by the filesystem before allowing replacement.
	return checkDownloadAccess(handle, expected, downloadSecurity)
}

func (dst *downloadAccess) verifyDACL() error {
	return checkDownloadAccess(windows.Handle(dst.file.Fd()), dst.dacl, downloadSecurity)
}

func checkDownloadAccess(handle windows.Handle, expected string, fields windows.SECURITY_INFORMATION) error {
	got, err := windows.GetSecurityInfo(handle, windows.SE_FILE_OBJECT, fields)
	if err != nil {
		return err
	}
	if expected == "" || got.String() != expected {
		return errors.New("download access control list changed or could not be verified")
	}
	return nil
}
