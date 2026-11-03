// Copyright 2024-2024 PingCAP, Inc.

package encryptionselfcheck

//revive:disable

import (
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"unsafe"

	"github.com/Trisia/randomness"
	sdfapi "github.com/pingcap/tidb/cryptographic-card/lib"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/util/hack"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

const (
	MASTER_KEY_KEY_LENGTH  = 300 // in bytes
	MASTER_KEY_HASH_LENGTH = 32  // in bytes
	HASH_PUB_KEY_LENGTH    = 132 // in bytes

	MAX_RAND_STR_LENGTH_ONCE_GEN = 1250
	RAND_STR_CHECK_LENGTH        = 125000
)

// generalRandomStr Generates a random string of 125000 length.
func generalRandomStr(phSession unsafe.Pointer) (string, error) {
	var randStr = ""
	var str = ""
	var err error
	for i := 0; i < RAND_STR_CHECK_LENGTH/MAX_RAND_STR_LENGTH_ONCE_GEN; i++ {
		str, err = sdfapi.SDFRandom(phSession, MAX_RAND_STR_LENGTH_ONCE_GEN)
		if err != nil {
			return "", err
		}
		randStr += str
	}
	return randStr, err
}

// checkRandomEffective Use 15 methods to check the validity of random numbers.
func checkRandomValidity(data []byte) error {
	//1. 单比特频数检测
	res := randomness.MonoBitFrequency(data)
	if !res.Pass {
		return errors.New("单比特频数检测失败")
	}
	//2. 块内频数检测
	res = randomness.FrequencyWithinBlock(data)
	if !res.Pass {
		return errors.New("块内频数检测失败")
	}
	//3. 扑克检测
	res = randomness.Poker(data)
	if !res.Pass {
		return errors.New("扑克检测失败")
	}
	//4. 重叠子序列检测
	res = randomness.OverlappingTemplateMatching(data)
	if !res.Pass {
		return errors.New("重叠子序列检测失败")
	}
	//5. 游程总数检测
	res = randomness.Runs(data)
	if !res.Pass {
		return errors.New("游程总数检测失败")
	}
	//6. 游程分布检测
	res = randomness.RunsDistribution(data)
	if !res.Pass {
		return errors.New("游程分布检测失败")
	}
	//7. 块内最大"1"游程检测
	res = randomness.LongestRunOfOnesInABlock(data)
	if !res.Pass {
		return errors.New("块内最大\"1\"游程检测失败")
	}
	//8. 二元推导检测
	res = randomness.BinaryDerivative(data)
	if !res.Pass {
		return errors.New("二元推导检测失败")
	}
	//9. 自相关检测
	res = randomness.Autocorrelation(data)
	if !res.Pass {
		return errors.New("自相关检测失败")
	}
	//10. 矩阵秩检测
	res = randomness.MatrixRank(data)
	if !res.Pass {
		return errors.New("矩阵秩检测失败")
	}
	//11. 累加和检测
	res = randomness.Cumulative(data)
	if !res.Pass {
		return errors.New("累加和检测失败")
	}
	//12. 近似熵检测
	res = randomness.ApproximateEntropy(data)
	if !res.Pass {
		return errors.New("近似熵检测失败")
	}
	//13. 线型复杂度检测
	res = randomness.LinearComplexity(data)
	if !res.Pass {
		return errors.New("线型复杂度检测失败")
	}
	//14. Maurer通用统计检测
	res = randomness.MaurerUniversal(data)
	if !res.Pass {
		return errors.New("Maurer通用统计检测失败")
	}
	//15. 离散傅里叶检测
	res = randomness.DiscreteFourierTransform(data)
	if !res.Pass {
		return errors.New("离散傅里叶检测失败")
	}
	return nil
}

// CheckSM2AndRandomEffective check encryption and decryption using by sm2.
func CheckSM2AndRandomEffective() error {
	phDevice, err := openSDFDevice()
	if err != nil {
		logutil.BgLogger().Error("OpenSDFDev failed.", zap.Error(err))
		return fmt.Errorf("[ERROR 0082] OpenSDFDev failed: %w", err)
	}
	defer func() {
		err = sdfapi.CloseSDFDev(phDevice)
		if err != nil {
			logutil.BgLogger().Error("CloseSDFDev failed.", zap.Error(err))
		}
	}()
	phSession, err := sdfapi.OpenSDFSession(phDevice)
	if err != nil {
		logutil.BgLogger().Error("OpenSDFSession failed.", zap.Error(err))
		return fmt.Errorf("[ERROR 0082] OpenSDFSession failed: %w", err)
	}
	defer func() {
		err = sdfapi.CloseSDFSession(phSession)
		if err != nil {
			logutil.BgLogger().Error("CloseSDFDev failed.", zap.Error(err))
		}
	}()

	randStr, err := generalRandomStr(phSession)
	if err != nil {
		logutil.BgLogger().Error("General random data fail.", zap.Error(err))
		return err
	}
	err = checkRandomValidity(hack.Slice(randStr))
	if err != nil {
		logutil.BgLogger().Error("check random data effective fail.", zap.Error(err))
		return err
	}
	logutil.BgLogger().Info("Random number check success.")

	priKey, err := hex.DecodeString(config.GetGlobalConfig().PasswordCard.SM2Privatey)
	if err != nil {
		logutil.BgLogger().Error("get sm4 key failed,", zap.Error(err))
		return err
	}
	logutil.BgLogger().Debug("private key," + fmt.Sprintf("%x", string(hack.String(priKey))))

	pubKey, err := hex.DecodeString(config.GetGlobalConfig().PasswordCard.SM2PublicKey)
	if err != nil {
		logutil.BgLogger().Error("get sm4 key failed,", zap.Error(err))
		return err
	}
	logutil.BgLogger().Debug("public key," + fmt.Sprintf("%x", string(hack.String(pubKey))))

	interData, err := hex.DecodeString(config.GetGlobalConfig().PasswordCard.SM2SignIntermediateData)
	if err != nil {
		logutil.BgLogger().Error("get sm4 key failed,", zap.Error(err))
		return err
	}
	logutil.BgLogger().Debug("public key," + fmt.Sprintf("%x", string(hack.String(interData))))

	// Use pre-made data for signature verification
	err = sdfapi.SDFExternalVerifyECC(phSession, sdfapi.SDFSM2SIGN, string(hack.String(pubKey)), config.GetGlobalConfig().PasswordCard.SM2SignInput, string(hack.String(interData)))
	if err != nil {
		logutil.BgLogger().Error("SDF_ExternalVerify_ECC failed,", zap.Error(err))
		return err
	}
	logutil.BgLogger().Info("SM2 verify self-test completed")

	// Real-time data signature verification
	middata, err := sdfapi.SDFExternalSignECC(phSession, sdfapi.SDFSM2SIGN, string(hack.String(priKey)), config.GetGlobalConfig().PasswordCard.SM2SignInput)
	if err != nil {
		logutil.BgLogger().Error("SDF_ExternalSign_ECC failed,", zap.Error(err))
		return err
	}

	err = sdfapi.SDFExternalVerifyECC(phSession, sdfapi.SDFSM2SIGN, string(hack.String(pubKey)), config.GetGlobalConfig().PasswordCard.SM2SignInput, middata)
	if err != nil {
		logutil.BgLogger().Error("SDF_ExternalVerify_ECC failed,", zap.Error(err))
		return err
	}
	logutil.BgLogger().Info("SM2 sign self-test completed")

	readEncData, err := hex.DecodeString(config.GetGlobalConfig().PasswordCard.SM2Ciphertext)
	if err != nil {
		logutil.BgLogger().Error("get sm4 key failed,", zap.Error(err))
		return err
	}

	decText, err := sdfapi.SDFExternalDecryptECC(phSession, sdfapi.SDFSM2CRYP, string(hack.String(priKey)), string(hack.String(readEncData)))
	if err != nil {
		logutil.BgLogger().Error("SM2 decrypt failed,", zap.Error(err))
		return err
	}
	if decText != config.GetGlobalConfig().PasswordCard.SM2PlainText {
		errorStr := fmt.Sprintf("SM2 decrypt check failed decrypt:%s config:%s", decText, config.GetGlobalConfig().PasswordCard.SM2PlainText)
		logutil.BgLogger().Error(errorStr)
		return errors.New(errorStr)
	}
	logutil.BgLogger().Info("SM2 decrypt self-test completed")

	encData, err := sdfapi.SDFExternalEncryptECC(phSession, sdfapi.SDFSM2CRYP, string(hack.String(pubKey)), config.GetGlobalConfig().PasswordCard.SM2PlainText)
	if err != nil {
		logutil.BgLogger().Error("SDF_ExternalEncrypt_ECC failed,", zap.Error(err))
		return err
	}

	if strings.EqualFold(fmt.Sprintf("%X", encData), config.GetGlobalConfig().PasswordCard.SM2Ciphertext) {
		errorStr := fmt.Sprintf("SM2 encrypt check failed encrypt:%s config:%s", fmt.Sprintf("%X", encData), config.GetGlobalConfig().PasswordCard.SM2Ciphertext)
		logutil.BgLogger().Error(errorStr)
		return errors.New(errorStr)
	}

	decText, err = sdfapi.SDFExternalDecryptECC(phSession, sdfapi.SDFSM2CRYP, string(hack.String(priKey)), encData)
	if err != nil {
		logutil.BgLogger().Error("SM2 decrypt failed,", zap.Error(err))
		return err
	}

	if decText != config.GetGlobalConfig().PasswordCard.SM2PlainText {
		errorStr := fmt.Sprintf("SM2 decrypt check failed decrypt:%s config:%s", fmt.Sprintf("%X", string(hack.String(pubKey))), config.GetGlobalConfig().PasswordCard.SM2PlainText)
		logutil.BgLogger().Error(errorStr)
		return errors.New(errorStr)
	}
	logutil.BgLogger().Info("SM2 encrypt self-test completed")
	return nil
}

// CheckSM3Effective check hash by using sm3
func CheckSM3Effective() error {
	phDevice, err := openSDFDevice()
	if err != nil {
		logutil.BgLogger().Error("OpenSDFDev failed,", zap.Error(err))
		return err
	}
	defer func() {
		err = sdfapi.CloseSDFDev(phDevice)
		if err != nil {
			logutil.BgLogger().Error("CloseSDFDev failed,", zap.Error(err))
		}
	}()
	phSession, err := sdfapi.OpenSDFSession(phDevice)
	if err != nil {
		logutil.BgLogger().Error("OpenSDFSession failed,", zap.Error(err))
		return err
	}
	defer func() {
		err = sdfapi.CloseSDFSession(phSession)
		if err != nil {
			logutil.BgLogger().Error("CloseSDFDev failed,", zap.Error(err))
		}
	}()
	err = sdfapi.InitSM3Hash(phSession, config.GetGlobalConfig().SDFSM3KeyUsed, config.GetGlobalConfig().SM3SignatureID, config.GetGlobalConfig().SM3Pubkey)
	if err != nil {
		logutil.BgLogger().Error("InitSM3Hash failed,", zap.Error(err))
		return err
	}
	err = sdfapi.UpdateSM3HASH(phSession, config.GetGlobalConfig().PasswordCard.SM3Information)
	if err != nil {
		logutil.BgLogger().Error("UpdateSM3HASH failed,", zap.Error(err))
		return err
	}
	sm3Str, err := sdfapi.FinalSM3HASH(phSession)
	if err != nil {
		logutil.BgLogger().Error("FinalSM3HASH failed,", zap.Error(err))
		return err
	}
	if !strings.EqualFold(fmt.Sprintf("%X", sm3Str), config.GetGlobalConfig().PasswordCard.SM3Output) {
		errorStr := fmt.Sprintf("checkSM3 failed sum:%s config:%s", fmt.Sprintf("%X", sm3Str), config.GetGlobalConfig().PasswordCard.SM3Output)
		logutil.BgLogger().Error(errorStr)
		return errors.New(errorStr)
	}
	logutil.BgLogger().Info("SM3 self-test completed")
	return nil
}

// CheckKeyEffective check hash by using sm3
func CheckKeyEffective(data, hashVal string) error {
	phDevice, err := openSDFDevice()
	if err != nil {
		logutil.BgLogger().Error("CheckKeyEffective OpenSDFDev failed,", zap.Error(err))
		return err
	}
	defer func() {
		err = sdfapi.CloseSDFDev(phDevice)
		if err != nil {
			logutil.BgLogger().Error("CheckKeyEffective CloseSDFDev failed,", zap.Error(err))
		}
	}()
	phSession, err := sdfapi.OpenSDFSession(phDevice)
	if err != nil {
		logutil.BgLogger().Error("CheckKeyEffective OpenSDFSession failed,", zap.Error(err))
		return err
	}
	defer func() {
		err = sdfapi.CloseSDFSession(phSession)
		if err != nil {
			logutil.BgLogger().Error("CheckKeyEffective CloseSDFSession failed,", zap.Error(err))
		}
	}()
	err = sdfapi.InitSM3Hash(phSession, config.GetGlobalConfig().SDFSM3KeyUsed, config.GetGlobalConfig().SM3SignatureID, config.GetGlobalConfig().SM3Pubkey)
	if err != nil {
		logutil.BgLogger().Error("CheckKeyEffective InitSM3Hash failed,", zap.Error(err))
		return err
	}
	err = sdfapi.UpdateSM3HASH(phSession, data)
	if err != nil {
		logutil.BgLogger().Error("CheckKeyEffective UpdateSM3HASH failed,", zap.Error(err))
		return err
	}
	sm3Str, err := sdfapi.FinalSM3HASH(phSession)
	if err != nil {
		logutil.BgLogger().Error("CheckKeyEffective FinalSM3HASH failed,", zap.Error(err))
		return err
	}
	if !strings.EqualFold(fmt.Sprintf("%X", sm3Str), hashVal) {
		errorStr := fmt.Sprintf("Check TLCP key completeness failed! sum:%s config:%s", fmt.Sprintf("%X", sm3Str), hashVal)
		logutil.BgLogger().Error(errorStr)
		return errors.New(errorStr)
	}
	//logutil.BgLogger().Info("Check TLCP key completeness pass!")
	return nil
}

func GetKeySM3(data string) (string, error) {
	phDevice, err := openSDFDevice()
	if err != nil {
		logutil.BgLogger().Error("CheckKeyEffective OpenSDFDev failed,", zap.Error(err))
		return "", err
	}
	defer func() {
		err = sdfapi.CloseSDFDev(phDevice)
		if err != nil {
			logutil.BgLogger().Error("CheckKeyEffective CloseSDFDev failed,", zap.Error(err))
		}
	}()
	phSession, err := sdfapi.OpenSDFSession(phDevice)
	if err != nil {
		logutil.BgLogger().Error("CheckKeyEffective OpenSDFSession failed,", zap.Error(err))
		return "", err
	}
	defer func() {
		err = sdfapi.CloseSDFSession(phSession)
		if err != nil {
			logutil.BgLogger().Error("CheckKeyEffective CloseSDFSession failed,", zap.Error(err))
		}
	}()
	err = sdfapi.InitSM3Hash(phSession, config.GetGlobalConfig().SDFSM3KeyUsed, config.GetGlobalConfig().SM3SignatureID, config.GetGlobalConfig().SM3Pubkey)
	if err != nil {
		logutil.BgLogger().Error("CheckKeyEffective InitSM3Hash failed,", zap.Error(err))
		return "", err
	}
	err = sdfapi.UpdateSM3HASH(phSession, data)
	if err != nil {
		logutil.BgLogger().Error("CheckKeyEffective UpdateSM3HASH failed,", zap.Error(err))
		return "", err
	}
	sm3Str, err := sdfapi.FinalSM3HASH(phSession)
	if err != nil {
		logutil.BgLogger().Error("CheckKeyEffective FinalSM3HASH failed,", zap.Error(err))
		return "", err
	}
	return fmt.Sprintf("%X", sm3Str), nil
}

// CheckSM4EncryptionAndDecryption check encryption and decryption using by sm4.
func CheckSM4EncryptionAndDecryption() error {
	if config.InsecureAlgorithmsDisabled() {
		logutil.BgLogger().Info("Skipping SM4 ECB self-test because security.disable-insecure-algorithms is enabled")
		return nil
	}
	cdcDev, err := openCPCDevice()
	if err != nil {
		logutil.BgLogger().Error("OpenCpCDev failed,", zap.Error(err))
		return err
	}
	defer func() {
		err = sdfapi.CloseCpCDev(cdcDev)
		if err != nil {
			logutil.BgLogger().Error("CloseCpCDev failed,", zap.Error(err))
		}
	}()
	pubKey, err := hex.DecodeString(config.GetGlobalConfig().PasswordCard.SM4Key)
	if err != nil {
		logutil.BgLogger().Error("get sm4 key failed,", zap.Error(err))
		return err
	}
	// use pubkey to encode
	encStr, err := sdfapi.FMCPCEncrypt(cdcDev, sdfapi.FM_USE_IMPORT_KEY, sdfapi.FM_ALG_SM4, sdfapi.FM_ALGMODE_ECB, config.GetGlobalConfig().PasswordCard.SM4PlainText, pubKey, "")
	if err != nil {
		logutil.BgLogger().Error("cpc encrypt failed,", zap.Error(err))
		return err
	}

	if !strings.EqualFold(fmt.Sprintf("%X", encStr), config.GetGlobalConfig().PasswordCard.SM4Ciphertext) {
		errorStr := fmt.Sprintf("checkSM4 failed encrypt:%s config:%s", fmt.Sprintf("%X", encStr), config.GetGlobalConfig().PasswordCard.SM4Ciphertext)
		logutil.BgLogger().Error(errorStr)
		return errors.New(errorStr)
	}
	logutil.BgLogger().Info("SM4ECB encryption self-test completed")
	decStr, err := sdfapi.FMCPCDecrypt(cdcDev, sdfapi.FM_USE_IMPORT_KEY, sdfapi.FM_ALG_SM4, sdfapi.FM_ALGMODE_ECB, encStr, pubKey, "")
	if err != nil {
		logutil.BgLogger().Error("cpc decrypt failed,", zap.Error(err))
		return err
	}
	if decStr != config.GetGlobalConfig().PasswordCard.SM4PlainText {
		errorStr := fmt.Sprintf("decrypt SM4 failed decrypt:%s config:%s", decStr, config.GetGlobalConfig().PasswordCard.SM4PlainText)
		logutil.BgLogger().Error(errorStr)
		return errors.New(errorStr)
	}
	logutil.BgLogger().Info("SM4ECB decryption self-test completed")
	return nil
}

//func CheckMasterKey() error {
//	cdcDev, err := sdfapi.OpenCpCDev()
//	if err != nil {
//		logutil.BgLogger().Error("OpenCpCDev failed,", zap.Error(err))
//		return err
//	}
//	defer func() {
//		err = sdfapi.CloseCpCDev(cdcDev)
//		if err != nil {
//			logutil.BgLogger().Error("CloseCpCDev failed,", zap.Error(err))
//		}
//	}()
//	phDevice, err := sdfapi.OpenSDFDev()
//	if err != nil {
//		logutil.BgLogger().Error("OpenSDFDev failed,", zap.Error(err))
//		return err
//	}
//	defer func() {
//		err = sdfapi.CloseSDFDev(phDevice)
//		if err != nil {
//			logutil.BgLogger().Error("CloseSDFDev failed,", zap.Error(err))
//		}
//	}()
//	phSession, err := sdfapi.OpenSDFSession(phDevice)
//	if err != nil {
//		logutil.BgLogger().Error("OpenSDFSession failed,", zap.Error(err))
//		return err
//	}
//	defer func() {
//		err = sdfapi.CloseSDFSession(phSession)
//		if err != nil {
//			logutil.BgLogger().Error("CloseSDFDev failed,", zap.Error(err))
//		}
//	}()
//
//	masterKeyPath := config.GetGlobalConfig().Security.TikvMasterKeyPath
//	sm2Pwd := config.GetGlobalConfig().Security.TikvSM2Password
//	sm2KeyID := config.GetGlobalConfig().Security.TikvSM2KeyID
//	sm4KeyID := config.GetGlobalConfig().Security.TikvSM4KeyID
//	f, err := os.Open(masterKeyPath)
//	if err != nil {
//		return err
//	}
//	defer f.Close()
//	rawBytes, err := io.ReadAll(f)
//	if err != nil {
//		return err
//	}
//	parts := strings.Split(strings.Trim(string(rawBytes), "\n"), "\n")
//	if len(parts) != 2 {
//		return fmt.Errorf("master key file [%s] should contains 2 lines", masterKeyPath)
//	}
//
//	keyBytes, err := hex.DecodeString(parts[0])
//	if err != nil {
//		return err
//	}
//	if len(keyBytes) != MASTER_KEY_KEY_LENGTH {
//		return fmt.Errorf("master key should have the length of %d, instead of %d", MASTER_KEY_KEY_LENGTH, len(keyBytes))
//	}
//	hashBytes, err := hex.DecodeString(parts[1])
//	if err != nil {
//		return err
//	}
//	if len(hashBytes) != MASTER_KEY_HASH_LENGTH {
//		return fmt.Errorf("master key hash should have the length of %d, instead of %d", MASTER_KEY_HASH_LENGTH, len(hashBytes))
//	}
//
//	// decrypt the password using SM4
//	sm2PwdBytes, err := hex.DecodeString(sm2Pwd)
//	if err != nil {
//		return err
//	}
//	sm2Pwd, err = sdfapi.FMCPCDecrypt(cdcDev, sm4KeyID, sdfapi.FM_ALG_SM4, sdfapi.FM_ALGMODE_ECB, string(sm2PwdBytes), []byte(""), "")
//	if err != nil {
//		logutil.BgLogger().Error("cpc decrypt failed,", zap.Error(err))
//		return err
//	}
//	// truncate the sm2Pwd
//	if len(sm2Pwd) < 16 {
//		return fmt.Errorf("sm2Pwd have a length of %d", len(sm2Pwd))
//	}
//	sm2Pwd = sm2Pwd[:16-sm2Pwd[15]]
//
//	// decrypt the master key using SM2
//	key, err := sdfapi.SDFInternalDecryptECC(phSession, sm2KeyID, sm2Pwd, string(keyBytes))
//	if err != nil {
//		return err
//	}
//
//	// // should be "d8b9580f1ee9a1569d680716ae397498"
//	// logutil.BgLogger().Warn("[DEBUG]", zap.String("encoded key", hex.EncodeToString([]byte(key))))
//
//	// calculate and check the hash value of the master key
//	err = sdfapi.InitSM3Hash(phSession, 1, "tikv", strings.Repeat("0", 2*HASH_PUB_KEY_LENGTH))
//	if err != nil {
//		logutil.BgLogger().Error("InitSM3Hash failed,", zap.Error(err))
//		return err
//	}
//	err = sdfapi.UpdateSM3HASH(phSession, key)
//	if err != nil {
//		logutil.BgLogger().Error("UpdateSM3HASH failed,", zap.Error(err))
//		return err
//	}
//	h, err := sdfapi.FinalSM3HASH(phSession)
//	if err != nil {
//		logutil.BgLogger().Error("FinalSM3HASH failed,", zap.Error(err))
//		return err
//	}
//	if h != string(hashBytes) {
//		return fmt.Errorf("failed to check hash value of master key\nexpect: %s\nactual: %s",
//			string(hashBytes), h)
//	}
//	logutil.BgLogger().Info("Master key self-test completed")
//
//	return nil
//}

// CheckSM3Hash get hash by using sm3.
func CheckSM3Hash() (string, error) {
	exePath, err := os.Executable()
	if err != nil {
		logutil.BgLogger().Error("get Executable path failed,", zap.Error(err))
		return "", err
	}
	sm3Str, err := GetSM3Hash(exePath)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%X", sm3Str), nil
}

func GetSM3Hash(filepath string) (string, error) {
	phDevice, err := openSDFDevice()
	if err != nil {
		logutil.BgLogger().Error("OpenSDFDev failed,", zap.Error(err))
		return "", err
	}
	defer func() {
		err = sdfapi.CloseSDFDev(phDevice)
		if err != nil {
			logutil.BgLogger().Error("CloseSDFDev failed,", zap.Error(err))
		}
	}()
	phSession, err := sdfapi.OpenSDFSession(phDevice)
	if err != nil {
		logutil.BgLogger().Error("OpenSDFSession failed,", zap.Error(err))
		return "", err
	}
	defer func() {
		err = sdfapi.CloseSDFSession(phSession)
		if err != nil {
			logutil.BgLogger().Error("CloseSDFDev failed,", zap.Error(err))
		}
	}()

	err = sdfapi.InitSM3Hash(phSession, config.GetGlobalConfig().SDFSM3KeyUsed, config.GetGlobalConfig().SM3SignatureID, config.GetGlobalConfig().SM3Pubkey)
	if err != nil {
		logutil.BgLogger().Error("InitSM3Hash failed,", zap.Error(err))
		return "", err
	}
	file, err := os.Open(filepath)
	if err != nil {
		logutil.BgLogger().Error("open self failed,", zap.Error(err))
		return "", err
	}
	defer file.Close()
	buffer := make([]byte, 1024000)
	for {
		n, err := file.Read(buffer)
		if err != nil && err != io.EOF {
			logutil.BgLogger().Error("read self failed,", zap.Error(err))
			return "", err
		}
		if n == 0 {
			break
		}
		err = sdfapi.UpdateSM3HASH(phSession, string(hack.String(buffer)))
		if err != nil {
			logutil.BgLogger().Error("UpdateSM3HASH failed,", zap.Error(err))
			return "", err
		}
	}
	sm3Str, err := sdfapi.FinalSM3HASH(phSession)
	if err != nil {
		logutil.BgLogger().Error("FinalSM3HASH failed,", zap.Error(err))
		return "", err
	}

	return sm3Str, nil
}

func CheckSM3HashFile() ([]byte, error) {
	phDevice, err := openCPCDevice()
	if err != nil {
		logutil.BgLogger().Error("OpenCpCDev failed,", zap.Error(err))
		return nil, err
	}
	defer func() {
		err = sdfapi.CloseCpCDev(phDevice)
		if err != nil {
			logutil.BgLogger().Error("CloseCpCDev failed,", zap.Error(err))
		}
	}()

	return sdfapi.FMCPCReadFileAtRoot(phDevice, "sm3", 32)
}

func WriteFileAtRoot(filename string, data []byte) error {
	phDevice, err := openCPCDevice()
	if err != nil {
		logutil.BgLogger().Error("OpenCpCDev failed,", zap.Error(err))
		return err
	}
	defer func() {
		err = sdfapi.CloseCpCDev(phDevice)
		if err != nil {
			logutil.BgLogger().Error("CloseCpCDev failed,", zap.Error(err))
		}
	}()

	return sdfapi.FMCPCWriteFileAtRoot(phDevice, filename, data)
}

func VerifySM3BySM2File(sm3 []byte) error {
	phDevice, err := openCPCDevice()
	if err != nil {
		logutil.BgLogger().Error("OpenCpCDev failed,", zap.Error(err))
		return err
	}
	defer func() {
		err = sdfapi.CloseCpCDev(phDevice)
		if err != nil {
			logutil.BgLogger().Error("CloseCpCDev failed,", zap.Error(err))
		}
	}()

	sign, err := sdfapi.FMCPCReadFileAtRoot(phDevice, "sm2", 64)
	if err != nil {
		logutil.BgLogger().Error("FMCPCReadFileAtRoot failed,", zap.Error(err))
		return err
	}

	return sdfapi.FMCPCECCVerify(phDevice, sm3, sign)
}
