package main

import (
	"fmt"
	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
	"log"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
)

//var skipFileNames []string

var skipFileNames = []string{"selectedTxs_300K.csv", ".git"}

const (
	sshUserName     = "ubuntu"
	sshPassword     = "xxx"
	scrFolderPath   = "D:\\xxx"
	dstFolderPath   = "/home/ubuntu/workspace/"
	isCopyTopFolder = true
)

func main() {
	sshAddresses := []string{"xxx", "xxx"}
	ports := []int{22}
	sendFileToServers(sshAddresses, ports)
}

func sendFileToServers(sshAddresses []string, ports []int) {
	var wg sync.WaitGroup
	wg.Add(len(sshAddresses) * len(ports))
	for _, addr := range sshAddresses {
		for _, port := range ports {
			go sendFileToServer(addr, port, &wg)
		}
	}
	wg.Wait()
}

func sendFileToServer(sshAddress string, port int, wg *sync.WaitGroup) {
	defer wg.Done()

	uploadTool := newSshUploadTool(sshUserName, sshPassword, sshAddress, port)
	uploadTool.delRemoteFile()
	uploadTool.SSHCopyFolderOrFile(scrFolderPath, dstFolderPath, isCopyTopFolder)
	fmt.Println("done at:", sshAddress, port)
	uploadTool.closeClient()
}

type sshUploadTool struct {
	username string
	password string
	address  string
	port     int

	sftpClient *sftp.Client
	sshClient  *ssh.Client
	wg         sync.WaitGroup
}

func newSshUploadTool(username, password, address string, port int) *sshUploadTool {
	config := &ssh.ClientConfig{
		User: username,
		Auth: []ssh.AuthMethod{
			ssh.Password(password),
		},
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
	}
	sshClient, _ := ssh.Dial("tcp", fmt.Sprintf("%v:%v", address, port), config)

	// open an SFTP session over an existing ssh connection.
	sftpc, err := sftp.NewClient(sshClient)
	if err != nil {
		fmt.Println("open ssh fail!")
	}

	return &sshUploadTool{
		username:   username,
		password:   password,
		address:    address,
		port:       port,
		sftpClient: sftpc,
		sshClient:  sshClient,
	}
}

func (s *sshUploadTool) delRemoteFile() {
	session, err := s.sshClient.NewSession()
	if err != nil {
		fmt.Println(err)
		return
	}
	defer session.Close()

	err = session.Run("cd " + dstFolderPath + "blockemulator-crosschain/ ; rm -rf record/ & rm -rf result/ & rm -rf log/ & rm -rf chain_info/")
	if err != nil {
		fmt.Println(err)
	}
}

func (s *sshUploadTool) delRemoteFileWithSftp() {
	s.sftpClient.RemoveAll(dstFolderPath + "blockemulator-crosschain/record/")
	s.sftpClient.RemoveAll(dstFolderPath + "blockemulator-crosschain/result/")
	s.sftpClient.RemoveAll(dstFolderPath + "blockemulator-crosschain/log/")
}

func (s *sshUploadTool) closeClient() {
	err := s.sftpClient.Close()
	if err != nil {
		return
	}
	e := s.sshClient.Close()
	if e != nil {
		return
	}
}

func (s *sshUploadTool) SSHCopyFile(srcPath, dstPath string) error {
	defer s.wg.Done()

	// Open the source file
	srcFile, err := os.Open(srcPath)
	if err != nil {
		fmt.Println("open srcPath fail!")
		return err
	}
	defer srcFile.Close()

	// 如果远程文件所在的文件夹不存在，则创建文件夹
	dir := path.Dir(dstPath)
	err = s.sftpClient.MkdirAll(dir)
	if err != nil {
		fmt.Println("Error creating remote directory:", err)
		return err
	}

	// Create the destination file
	dstFile, err := s.sftpClient.Create(dstPath)
	if err != nil {
		fmt.Println("open dstPath fail!")
		return err
	}
	defer dstFile.Close()

	// write to file
	if _, err := dstFile.ReadFrom(srcFile); err != nil {
		return err
	} else {
		fmt.Println("success:", srcPath, dstPath)
	}
	return nil
}

/*
scrFolderPath 本地 文件夹(A) 路径
desFolderPath 服务器 文件夹(B) 路径
isCopyTopFolder if true, 在 B 新建 A ，然后拷贝 ，if false 直接将 A 中内容拷贝到 B
*/
func (s *sshUploadTool) SSHCopyFolderOrFile(scrFolderPath, desFolderPath string, isCopyTopFolder bool) {

	temp := strings.ReplaceAll(scrFolderPath, `/`, `\`)

	temp = strings.TrimSuffix(temp, `\`)
	desPath := ""
	result := strings.Split(temp, `\`)
	if !IsDir(temp) {
		desPath = desFolderPath + `/` + result[len(result)-1]
		fmt.Println(scrFolderPath, desPath)
		s.SSHCopyFile(scrFolderPath, desPath)
		return
	}

	var files []string
	err := filepath.Walk(scrFolderPath, visit(&files))
	if err != nil {
		panic(err)
	}

	s.wg.Add(len(files))
	for _, file := range files {
		if inWhiteList(file) {
			s.wg.Done()
			continue
		}

		index := result[len(result)-1]

		if isCopyTopFolder {
			desPath = desFolderPath + `/` + index + strings.ReplaceAll(strings.SplitN(file, index, 2)[1], `\`, "/")
		} else {
			desPath = desFolderPath + strings.ReplaceAll(strings.SplitN(file, index, 2)[1], `\`, "/")
		}

		go s.SSHCopyFile(file, desPath)
	}
	s.wg.Wait()
}

func inWhiteList(s string) bool {
	for _, v := range skipFileNames {
		if strings.Contains(s, v) {
			return true
		}
	}
	return false
}

func visit(files *[]string) filepath.WalkFunc {
	return func(path string, info os.FileInfo, err error) error {
		if err != nil {
			log.Fatal(err)
		}
		if !info.IsDir() {
			*files = append(*files, path)
		}
		return nil
	}
}

// 判断所给路径文件/文件夹是否存在
func PathExists(path string) (bool, error) {
	_, err := os.Stat(path)
	if err == nil {
		return true, nil
	}
	//isnotexist来判断，是不是不存在的错误
	if os.IsNotExist(err) { //如果返回的错误类型使用os.isNotExist()判断为true，说明文件或者文件夹不存在
		return false, nil
	}
	return false, err //如果有错误了，但是不是不存在的错误，所以把这个错误原封不动的返回
}

// 判断所给路径是否为文件夹
func IsDir(path string) bool {
	s, err := os.Stat(path)
	if err != nil {

		return false
	}
	return s.IsDir()
}
