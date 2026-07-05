
#ifndef _FM_SGD_H_
#define _FM_SGD_H_ 1

#ifdef __cplusplus
	extern "C"{
#endif

#define FM_SDF_API_VERSION "1.0.5.0"

//对称算法标识
#define SGD_SM1_ECB		0x00000101
#define SGD_SM1_CBC		0x00000102
#define SGD_SM1_CFB		0x00000104
#define SGD_SM1_OFB		0x00000108
#define SGD_SM1_MAC		0x00000110
#define SGD_SM1_CTR		0x00000120

#define SGD_SSF33_ECB	0x00000201
#define SGD_SSF33_CBC	0x00000202
#define SGD_SSF33_CFB	0x00000204
#define SGD_SSF33_OFB	0x00000208
#define SGD_SSF33_MAC	0x00000210
#define SGD_SSF33_CTR	0x00000220

#define SGD_SM4_ECB		0x00000401
#define SGD_SM4_CBC		0x00000402
#define SGD_SM4_CFB		0x00000404
#define SGD_SM4_OFB		0x00000408
#define SGD_SM4_MAC		0x00000410

#define SGD_DES_ECB		0x00001001
#define SGD_DES_CBC		0x00001002
#define SGD_DES_CFB		0x00001004
#define SGD_DES_OFB		0x00001008
#define SGD_DES_MAC		0x00001010
#define SGD_DES_CTR		0x00001020

#define SGD_3DES_ECB	0x00002001
#define SGD_3DES_CBC	0x00002002
#define SGD_3DES_CFB	0x00002004
#define SGD_3DES_OFB	0x00002008
#define SGD_3DES_MAC	0x00002010
#define SGD_3DES_CTR	0x00002020

#define SGD_AES_ECB		0x00004001
#define SGD_AES_CBC		0x00004002
#define SGD_AES_CFB		0x00004004
#define SGD_AES_OFB		0x00004008
#define SGD_AES_MAC		0x00004010

//非对称算法标识
#define SGD_RSA			0x00010000
#define SGD_RSA_SIGN	0x00010100
#define SGD_RSA_ENC		0x00010200
#define SGD_SM2			0x00020100
#define SGD_SM2_1		0x00020200
#define SGD_SM2_2		0x00020400
#define SGD_SM2_3		0x00020800
//SM9 added by andy 2019.01.07
#define SGD_SM9_1		0x00040100		//SM9 IBC签名算法
#define SGD_SM9_2		0x00040200		//SM9 IBC密钥交换协议
#define SGD_SM9_4		0x00040400		//SM9 IBC密钥封装协议
#define SGD_SM9_8		0x00040800		//SM9 IBC加密算法
#define SGD_SM9_8_ECB	0x00040801		//SM9 IBC加密算法ECB加密模式
#define SGD_SM9_8_CBC	0x00040802		//SM9 IBC加密算法CBC加密模式
#define SGD_SM9_8_CFB	0x00040804		//SM9 IBC加密算法CFB加密模式
#define SGD_SM9_8_OFB	0x00040808		//SM9 IBC加密算法OFB加密模式

#define SGD_SM3			0x00000001
#define SGD_SHA1		0x00000002
#define SGD_SHA256		0x00000004
#define SGD_SHA384		0x00000008
#define SGD_SHA512		0x00000010
#define SGD_SHA224		0x00000020
#define SGD_MD5			0x00000040

//错误码定义
#define SDR_OK						0x0						//操作成功
#define SDR_BASE					0x01000000				//错误码基础值
#define SDR_UNKNOWERR				SDR_BASE + 0x00000001	//未知错误
#define SDR_NOTSUPPORT				SDR_BASE + 0x00000002	//不支持的接口调用
#define SDR_COMMFAIL				SDR_BASE + 0x00000003	//与设备通信失败
#define SDR_HARDFAIL				SDR_BASE + 0x00000004	//运算模块无响应
#define SDR_OPENDEVICE				SDR_BASE + 0x00000005	//打开设备失败
#define SDR_OPENSESSION				SDR_BASE + 0x00000006	//创建会话失败
#define SDR_PARDENY					SDR_BASE + 0x00000007	//无私钥使用权限
#define SDR_KEYNOTEXIST				SDR_BASE + 0x00000008	//不存在的密钥调用
#define SDR_ALGNOTSUPPORT			SDR_BASE + 0x00000009	//不支持的算法调用
#define SDR_ALGMODNOTSUPPORT		SDR_BASE + 0x0000000A	//不支持的算法模式调用
#define SDR_PKOPERR					SDR_BASE + 0x0000000B	//公钥运算失败
#define SDR_SKOPERR					SDR_BASE + 0x0000000C	//私钥运算失败
#define SDR_SIGNERR					SDR_BASE + 0x0000000D	//签名运算失败
#define SDR_VERIFYERR				SDR_BASE + 0x0000000E	//验证签名失败
#define SDR_SYMOPERR				SDR_BASE + 0x0000000F	//对称算法运算失败
#define SDR_STEPERR					SDR_BASE + 0x00000010	//多步运算步骤错误
#define SDR_FILESIZEERR				SDR_BASE + 0x00000011	//文件长度超出限制
#define SDR_FILENOEXIST				SDR_BASE + 0x00000012	//指定的文件不存在
#define SDR_FILEOFSERR				SDR_BASE + 0x00000013	//文件起始位置错误
#define SDR_KEYTYPEERR				SDR_BASE + 0x00000014	//密钥类型错误
#define SDR_KEYERR					SDR_BASE + 0x00000015	//密钥错误
#define SDR_ENCDATAERR				SDR_BASE + 0x00000016	//ECC加密数据错误
#define SDR_RANDERR					SDR_BASE + 0x00000017	//随机数产生失败
#define SDR_PRKRERR					SDR_BASE + 0x00000018	//私钥使用权限获取失败
#define SDR_MACERR					SDR_BASE + 0x00000019	//MAC运算失败
#define SDR_FILEEXISTS				SDR_BASE + 0x0000001A	//指定文件已存在
#define SDR_FILEWERR				SDR_BASE + 0x0000001B	//文件写入失败
#define SDR_NOBUFFER				SDR_BASE + 0x0000001C	//存储空间不足
#define SDR_INARGERR				SDR_BASE + 0x0000001D	//输入参数错误
#define SDR_OUTARGERR				SDR_BASE + 0x0000001E	//输出参数错误
#define SDR_USERIDERR				SDR_BASE + 0x0000001F	//用户标识错误



/*自定义误码*/
#define SDR_NOMANAGEMENTAUTH	SDR_BASE + 0x00000020	//管理权限不满足
#define SDR_NOOPERATIONAUTH		SDR_BASE + 0x00000021	//操作权限不满足
#define SDR_MALLOCERR			SDR_BASE + 0x00000022	//内存分配错误
#define SDR_HANDLENULL			SDR_BASE + 0x00000023	//句柄为空
#define SDR_PARAMETERSERR		SDR_BASE + 0x00000024	//参数错误
#define SDR_DEVICEERR			SDR_BASE + 0x00000025	//调用设备函数错误
#define SDR_CREATEFILEERR		SDR_BASE + 0x00000026	//创建文件失败
#define SDR_PRIVATEERR			SDR_BASE + 0x00000027	//私钥权限码错误
#define SDR_LENGTH_ERROR        SDR_BASE + 0x00000028   //传入的长度错误
#define SDR_INDEX_ERROR         SDR_BASE + 0x00000029   //密钥索引错误
#define SDR_KEYLENGTHERROR      SDR_BASE + 0x00000030   //密钥长度错误
#define SDR_MPASSWORDERROR      SDR_BASE + 0x00000031   //导入主密钥口令错误
#define SDR_UPASSWORDERROR      SDR_BASE + 0x00000032   //导入用户密钥口令错误

/************************设备信息结构**************************************/
typedef struct DeviceInfo_st
{
	unsigned char IssuerName[40];		//设备生产厂商名称
	unsigned char DeviceName[16];		//设备型号
	unsigned char DeviceSerial[16];		//设备编号，包含：日期（8字符）、批次号（3字符）、流水号（5字符）
	unsigned int  DeviceVersion;		//密码设备内部软件的版本号
	unsigned int  StandardVersion;		//密码设备支持的接口规范版本号
	unsigned int  AsymAlgAbility[2];	//前4字节表示支持的算法,表示方法为非对称算法标识按位或的结果
	unsigned int  SymAlgAbility;		//所有支持的对称算法，表示方法为对称算法标识按位或运算结果
	unsigned int  HashAlgAbility;		//所有支持的杂凑算法，表示方法为杂凑算法标识按位或运算结果
	unsigned int  BufferSize;			//支持的最大文件存储空间（单位字节）
}DEVICEINFO;

/*********************************RSA密钥结构*******************************/
#ifndef SGD_RSA_MAX_BITS
#define SGD_RSA_MAX_BITS 2048
#endif

#define LiteRSAref_MAX_BITS    2048
#define LiteRSAref_MAX_LEN     ((LiteRSAref_MAX_BITS + 7) / 8)
#define LiteRSAref_MAX_PBITS   ((LiteRSAref_MAX_BITS + 1) / 2)
#define LiteRSAref_MAX_PLEN    ((LiteRSAref_MAX_PBITS + 7)/ 8)

typedef struct RSArefPublicKeyLite_st
{
	unsigned int  bits;
	unsigned char m[LiteRSAref_MAX_LEN];
	unsigned char e[LiteRSAref_MAX_LEN];
}RSArefPublicKeyLite;

typedef struct RSArefPrivateKeyLite_st
{
	unsigned int  bits;
	unsigned char m[LiteRSAref_MAX_LEN];
	unsigned char e[LiteRSAref_MAX_LEN];
	unsigned char d[LiteRSAref_MAX_LEN];
	unsigned char prime[2][LiteRSAref_MAX_PLEN];
	unsigned char pexp[2][LiteRSAref_MAX_PLEN];
	unsigned char coef[LiteRSAref_MAX_PLEN];
}RSArefPrivateKeyLite;

#define ExRSAref_MAX_BITS    4096
#define ExRSAref_MAX_LEN     ((ExRSAref_MAX_BITS + 7) / 8)
#define ExRSAref_MAX_PBITS   ((ExRSAref_MAX_BITS + 1) / 2)
#define ExRSAref_MAX_PLEN    ((ExRSAref_MAX_PBITS + 7)/ 8)

typedef struct RSArefPublicKeyEx_st
{
	unsigned int  bits;
	unsigned char m[ExRSAref_MAX_LEN];
	unsigned char e[ExRSAref_MAX_LEN];
} RSArefPublicKeyEx;

typedef struct RSArefPrivateKeyEx_st
{
	unsigned int  bits;
	unsigned char m[ExRSAref_MAX_LEN];
	unsigned char e[ExRSAref_MAX_LEN];
	unsigned char d[ExRSAref_MAX_LEN];
	unsigned char prime[2][ExRSAref_MAX_PLEN];
	unsigned char pexp[2][ExRSAref_MAX_PLEN];
	unsigned char coef[ExRSAref_MAX_PLEN];
} RSArefPrivateKeyEx;

#if defined(SGD_RSA_MAX_BITS) && (SGD_RSA_MAX_BITS > LiteRSAref_MAX_BITS)
#define RSAref_MAX_BITS    ExRSAref_MAX_BITS
#define RSAref_MAX_LEN     ExRSAref_MAX_LEN
#define RSAref_MAX_PBITS   ExRSAref_MAX_PBITS
#define RSAref_MAX_PLEN    ExRSAref_MAX_PLEN

typedef struct RSArefPublicKeyEx_st  RSArefPublicKey;
typedef struct RSArefPrivateKeyEx_st  RSArefPrivateKey;
#else
#define RSAref_MAX_BITS    LiteRSAref_MAX_BITS
#define RSAref_MAX_LEN     LiteRSAref_MAX_LEN
#define RSAref_MAX_PBITS   LiteRSAref_MAX_PBITS
#define RSAref_MAX_PLEN    LiteRSAref_MAX_PLEN

typedef struct RSArefPublicKeyLite_st  RSArefPublicKey;
typedef struct RSArefPrivateKeyLite_st  RSArefPrivateKey;
#endif

typedef struct EnvelopedRSAKey_st {
	unsigned int ulSymmAlgID;								// 对称算法标识，限定ECB模式
	unsigned int ulBits;									// RSA密钥对的模长
	unsigned char cbEncryptedPriKey[11][RSAref_MAX_PLEN];   // RSA密钥对私钥的密文
	RSArefPublicKey PubKey;									// RSA密钥对的公钥
	unsigned int L;											// 用RSA保护公钥加密的对称密钥密文长度
	unsigned char C[512];									// 用RSA保护公钥加密的对称密钥密文
}EnvelopedRSAKey;


//#define ECCMAXBITS256
/******************************ECC密钥结构********************************/
#ifdef ECCMAXBITS256
#define ECCref_MAX_BITS			256
#else
#define ECCref_MAX_BITS			512
#endif
#define ECCref_MAX_LEN			((ECCref_MAX_BITS+7) / 8)

typedef struct ECCrefPublicKey_st
{
	unsigned int  bits;					//模长
	unsigned char x[ECCref_MAX_LEN]; 	//公钥x坐标
	unsigned char y[ECCref_MAX_LEN]; 	//公钥y坐标
} ECCrefPublicKey;

typedef struct ECCrefPrivateKey_st
{
    unsigned int  bits;				//模长
    unsigned char D[ECCref_MAX_LEN];//私钥
} ECCrefPrivateKey;


/*****************************ECC 密文结构********************************/
typedef struct ECCCipher_st
{
	unsigned char x[ECCref_MAX_LEN]; //与y组成椭圆曲线上的点（x，y）
	unsigned char y[ECCref_MAX_LEN]; //与x组成椭圆曲线上的点（x，y）
	unsigned char M[32]; //预留，用于支持带MAC输出的ECC算法
	unsigned int  L;				 //密文数据长度
	unsigned char C[136];			 //加密数据
}ECCCipher;


/****************************ECC 签名结构*********************************/
typedef struct ECCSignature_st
{
	unsigned char r[ECCref_MAX_LEN];	//签名的r部分
	unsigned char s[ECCref_MAX_LEN];	//签名的s部分
} ECCSignature;

/******************ECC加密密钥对保护结构**********************************/
typedef struct SDF_ENVELOPEDKEYBLOB
{
	unsigned long ulAsymmAlgID;
	unsigned long ulSymmAlgID;
	ECCCipher	  ECCCipherBlob;
	ECCrefPublicKey PubKey;
	unsigned char  cbEncryptedPriKey[64];
} ENVELOPEDKEYBLOB, *PENVELOPEDKEYBLOB;
//added by andy 2019.1.2
#define		SM9_SIGN			1//SM9签名验签
#define		SM9_ENCRYPT			2//SM9加解密
#define 	SM9ref_MAX_BITS				256
#define 	SM9ref_MAX_LEN					((SM9ref_MAX_BITS+7)/8)
#define 	SM9_MAX_USER_PUBKEY_LEN		255
/******************SM9 密钥结构**********************************/
typedef struct SM9refEncMastPublicKey_St {
	unsigned int bits; /* modulus bit length */
	unsigned char x[SM9ref_MAX_LEN];
	unsigned char y[SM9ref_MAX_LEN];
} SM9EncMastPublicKey;
typedef struct SM9refSignMasterPublicKey_St {
	unsigned int compressType;/*暂未提供compress type while 2,3 ya yb invalid ,while 4 use ya yb*/
	unsigned int bits; /* modulus bit length */
	unsigned char xa[SM9ref_MAX_LEN];
	unsigned char xb[SM9ref_MAX_LEN];
	unsigned char ya[SM9ref_MAX_LEN];
	unsigned char yb[SM9ref_MAX_LEN];
} SM9SignMastPublicKey;
typedef struct SM9refSignMastPrivateKey_St {
	unsigned int bits; /* modulus bit length */
	unsigned char s[SM9ref_MAX_LEN];
} SM9SignMastPrivateKey;
typedef struct SM9HashVal_st
{
	unsigned int  bits;
	unsigned char h[SM9ref_MAX_LEN];	
} SM9HashVal;
typedef struct SM9refEncMastPrivateKey_St {
	unsigned int bits; /* modulus bit length */
	unsigned char s[SM9ref_MAX_LEN];
} SM9EncMastPrivateKey;
//
typedef struct SM9refUserSignPrivateKey_st
{
	unsigned int bits;
	unsigned char x[SM9ref_MAX_LEN];
	unsigned char y[SM9ref_MAX_LEN];
}SM9UserSignPrivateKey;
typedef struct SM9refUserEncPrivateKey_st
{
	unsigned int compressType;/*暂未提供compress type while 2,3 ya yb invalid ,while 4 use ya yb*/
	unsigned int bits; /* modulus bit length */
	unsigned char xa[SM9ref_MAX_LEN];
	unsigned char xb[SM9ref_MAX_LEN];
	unsigned char ya[SM9ref_MAX_LEN];
	unsigned char yb[SM9ref_MAX_LEN];
}SM9UserEncPrivateKey;

//征求意见稿
typedef struct SM9refMasterPrivateKey_st
{
	unsigned int  bits;
	unsigned char s[SM9ref_MAX_LEN];
} SM9MasterPrivateKey;

typedef struct SM9refSignMasterPublicKey_st
{
	unsigned int  bits;
	unsigned char xa[SM9ref_MAX_LEN];
	unsigned char xb[SM9ref_MAX_LEN];
	unsigned char ya[SM9ref_MAX_LEN];
	unsigned char yb[SM9ref_MAX_LEN];
} SM9SignMasterPublicKey;

typedef struct SM9refEncMasterPublicKey_st
{
	unsigned int  bits;
	unsigned char x[SM9ref_MAX_LEN];
	unsigned char y[SM9ref_MAX_LEN];
} SM9EncMasterPublicKey;

typedef struct SM9refSignUserPrivateKey_st
{
	unsigned int  bits;
	unsigned char x[SM9ref_MAX_LEN];
	unsigned char y[SM9ref_MAX_LEN];
} SM9SignUserPrivateKey;

typedef struct SM9refEncUserPrivateKey_st
{
	unsigned int  bits;
	unsigned char xa[SM9ref_MAX_LEN];
	unsigned char xb[SM9ref_MAX_LEN];
	unsigned char ya[SM9ref_MAX_LEN];
	unsigned char yb[SM9ref_MAX_LEN];
} SM9EncUserPrivateKey;

typedef struct SM9refKeyPackage_st
{
	unsigned char x[SM9ref_MAX_LEN];
	unsigned char y[SM9ref_MAX_LEN];
} SM9KeyPackage;

typedef struct SM9refEncEnvelopedKey_st
{
	unsigned int   version;									//版本号
	unsigned int   ulSymmAlgID;								//对称算法标识, 限定ECB模式
	unsigned int   bits;									//用户加密密钥对的密钥位长
	unsigned char 	encryptedPriKey[SM9ref_MAX_LEN * 4];	//对称算法加密的密文，加密的原文为:SM9EncUserPrivateKey结构体中除去长度的剩余部分
	SM9EncMastPublicKey encMastPubKey;						//KGC的加密主公钥
	SM9EncMastPublicKey tmpMastPubKey;						//产生对称密钥的密钥封装数据的主公钥
	unsigned int userIDLen;									//用户标识长度
	unsigned char userID[256];								//用户标识，实际有效长度为userIDLen
	unsigned int   keyLen;									//对称密钥比特位数
	SM9KeyPackage  keyPackage;								//加密用户加密私钥的对称密钥的密钥封装数据
} SM9EncEnvelopedKey;

typedef struct SM9refSignEnvelopedKey_st
{
	unsigned int version;
	unsigned int ulSymmAlgID;								//对称算法标识，限定ECB模式
	unsigned int bits;
	unsigned char encryptedPriKey[SM9ref_MAX_LEN * 4];
	SM9SignMasterPublicKey signMastPubKey;
	SM9EncMasterPublicKey tmpMastPubKey;					//产生对称密钥的密钥封装数据的主公钥
	unsigned int userIDLen;
	unsigned char userID[256];
	unsigned int keyLen; 
	SM9KeyPackage keyPackage;
} SM9SignEnvelopedKey;

/*****************************SM9 密文结构********************************/
typedef struct SM9refCipher_st {
	unsigned int  enType;	/*加密方式 暂未提供*/
	unsigned char x[SM9ref_MAX_LEN];//C1 x 32
	unsigned char y[SM9ref_MAX_LEN];//C1 y 32
	unsigned char h[32];//C3 32
	unsigned int L; /*加密数据长度*/
	unsigned char C[SM9_MAX_USER_PUBKEY_LEN];/*密文*/
} SM9Cipher;
/*****************************SM9 签名结构********************************/
typedef struct SM9refSignature_st
{
	unsigned char h[SM9ref_MAX_LEN];
	unsigned char x[SM9ref_MAX_LEN];
	unsigned char y[SM9ref_MAX_LEN];
} SM9Signature;
/******************SM9密钥封装数据结构**********************************/
typedef struct SM9refKeyPackage_st_old {
	unsigned char k[SM9ref_MAX_LEN];/*生成的对称密钥*/
	unsigned char x[SM9ref_MAX_LEN];/*封装的交换密文，曲线上的点(x,y)*/
	unsigned char y[SM9ref_MAX_LEN];
} SM9KeyPackage_OLD;
/******************SM9加密密钥对保护结构**********************************/
typedef struct SM9refPairEncEnvelopedKey_st {
	unsigned int version;/*版本号*/
	unsigned int symAlgID;/*对称算法机制*/
	unsigned int aSymAlgID;/*SGD_SM4_ECB 非对称算法机制*/
	unsigned int bits;/*模长*/
	unsigned char encryptedPriKey[SM9ref_MAX_LEN*4];/*用户加密私钥原文*/
	SM9EncMastPublicKey encMasterPubKey;/*加密主公钥*/
	unsigned int userIDLen;/*用户ID长度*/
	unsigned char userID[SM9_MAX_USER_PUBKEY_LEN];/*用户ID*/
	SM9Cipher pairCipher;/*用保护公钥加密的对称密钥密文*/
} SM9PairEncEnvelopedKey;
/******************SM9签名密钥对保护结构**********************************/
typedef struct SM9refPairSignEnvelopedKey_st {
	unsigned int version;/*版本号*/
	unsigned int symAlgID;/*对称算法机制*/
	unsigned int aSymAlgID;/*SGD_SM4_ECB 非对称算法机制*/
	unsigned int bits;/*模长*/
	unsigned char encryptedPriKey[SM9ref_MAX_LEN*2];/*用户签名私钥原文*/
	SM9SignMastPublicKey encMasterPubKey;/*签名主公钥*/
	unsigned int userIDLen;/*用户ID长度*/
	unsigned char userID[SM9_MAX_USER_PUBKEY_LEN];/*用户ID*/
	SM9Cipher pairCipher;/*用保护公钥加密的对称密钥密文*/
} SM9PairSignEnvelopedKey;
/*****************ECC密钥对保护结构**********************************/
typedef struct ECCrefPairEnvelopedKey_st {
	unsigned int  version;                  //当前版本为1
	unsigned int  ulSymmAlgID;              //对称算法标识，限定ECB模式
	unsigned int  ulBits;                   //密钥对的密钥位长度
	unsigned char encryptedPriKey[64];      //密钥对sm9主私钥的密文
	ECCrefPublicKey pubKey;                 //密钥对的公钥
	ECCCipher      pairCipher;              //用保护公钥加密的对称密钥密文。
} ECCPairEnvelopedKey;

//征求意见稿
typedef struct EnvelopedECCKey_st {
	unsigned int ulAsymmAlgID;             // 保护对称密钥的ECC算法标识
	unsigned int ulSymmAlgID;              // 对称算法标识，限定ECB模式
	unsigned int ulBits;					// ECC密钥对的密钥位长度
	unsigned char cbEncryptedPriKey[ECCref_MAX_LEN];  // ECC密钥对私钥的密文
	ECCrefPublicKey PubKey;        // ECC密钥对的公钥
	ECCCipher ECCCipherBlob;    // 用ECC保护公钥加密的对称密钥密文结构
}EnvelopedECCKey;


/*************************************************************************/

/*
#define USER_KEY_START_INDEX  2
#define USER_KEY_END_INDEX    61
#define ENCRYPT_USER_KEY      63

#define UserKeyINDEX(i)   if(((2*i)<USER_KEY_START_INDEX)||((2*i+1)>USER_KEY_END_INDEX))\
								return SDR_INDEX_ERROR;

#define EncryptUserKey(i)  if(i<1||i>ENCRYPT_USER_KEY)\
							return SDR_INDEX_ERROR;
*/
#define UserKeyINDEX_RSA(i)   if(RSAKeyIndexCheck(i) == -1)\
							return SDR_INDEX_ERROR;

#define UserKeyINDEX_ECC(i)   if(ECCKeyIndexCheck(i) == -1)\
							return SDR_INDEX_ERROR;

#define EncryptUserKey(i)  if(SYMKeyIndexCheck(i) == -1)\
							return SDR_INDEX_ERROR;

#define MastKeyINDEX_SM9(i)   if(SM9MastKeyIndexCheck(i) == -1)\
							return SDR_INDEX_ERROR;

#define UserKeyINDEX_SM9(i)   if(SM9KeyIndexCheck(i) == -1)\
							return SDR_INDEX_ERROR;

#define UserKeyINDEX_SESSIONKEY(i)  if(SessionKeyIndexCheck(i) == -1)\
                                    return SDR_INDEX_ERROR;
/********************************设备管理类函数**************************/
/*
原型：	int SDF_OpenDevice(void **phDeviceHandle);
描述：	打开密码设备
参数：	phDeviceHandle[out]	返回设备句柄
返回值：0	成功
	    非0	失败，返回错误代码
备注：	phDeviceHandle由函数初始化并填写内容
*/
int SDF_OpenDevice(void **phDeviceHandle);

/*
6.1.1 打开设备（可指定配置文件路径）
原型：
int SDF_OpenDeviceWithPath
(
    char * pcCfgPath,
    unsigned int phDeviceHandle
);
描述：   打开密码设备
参数：   pcCfgPath[in]   配置文件部署目录（不包含配置文件名称，配置文件名称为swsds.ini）如：/etc/swhsm/
		phDeviceHandle[out] 返回设备句柄
返回值： 0 成功
        非0 失败，返回错误代码
备注： phDeviceHandle 由函数初始化并填写内容
*/
int SDF_OpenDeviceWithPath(char * pcCfgPath, void **phDeviceHandle);

/*
原型：	int SDF_OpenDeviceWithID(void **phDeviceHandle, unsigned char cID, int cType);
描述：	打开密码设备
参数：	phDeviceHandle[out]	    返回设备句柄
		cID[in]     密码设备索引，合法范围：[0，3]
		cType[in]   设备类型，有效值为：
				    FM_DEV_TYPE_PCIE_5_0X：PCIE 5.0系列密码卡
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	phDeviceHandle由函数初始化并填写内容
*/
int SDF_OpenDeviceWithID(void **phDeviceHandle, unsigned char cID, int cType);

/*
原型：
int SDF_OpenDeviceWithParameter
(
    unsigned int phDeviceHandle,
    char **argv
);
描述：   打开密码设备
参数：   phDeviceHandle[out] 返回设备句柄
	    Argv[in]
返回值： 0 成功
        非0 失败，返回错误代码
备注： phDeviceHandle 由函数初始化并填写内容
*/
int SDF_OpenDeviceWithParameter(void **phDeviceHandle, char **argv);

/*
6.1.1 打开设备（指定IP、端口）
原型：
int SDF_OpenDeviceWithIP
描述： 打开密码设备
参数：
phDeviceHandle[out] 返回设备句柄
返回值： 0 成功
非0 失败，返回错误代码
备注： phDeviceHandle 由函数初始化并填写内容
*/
int SDF_OpenDeviceWithIP(unsigned char *ip, unsigned int port,  void **phDeviceHandle);

/*
原型：	int SDF_CloseDevice(void *hDeviceHandle);
描述：	关闭密码设备，并释放相关资源
参数：	hDeviceHandle[in]	已打开的设备句柄
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_CloseDevice(void *hDeviceHandle);

/*
原型：	int SDF_OpenSession(void *hDeviceHandle, void **phSessionHandle);
描述：	创建与密码设备的会话
参数：	hDeviceHandle[in]	    已打开的设备句柄
	    phSessionHandle[out]	返回与密码设备建立的新会话句柄
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_OpenSession(void *hDeviceHandle, void **phSessionHandle);

/*
原型：	int SDF_CloseSession(void *hSessionHandle);
描述：	关闭与密码设备已建立的会话，并释放相关资源
参数：	hSessionHandle [in]	与密码设备已建立的会话句柄
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_CloseSession(void *hSessionHandle);

/*
原型：	
int SDF_GetDeviceInfo 
(
    void *hSessionHandle,
    DEVICEINFO *pstDeviceInfo
);
描述：	获取密码设备能力描述
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    pstDeviceInfo [out]	设备能力描述信息，内容及格式见设备信息定义
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_GetDeviceInfo (void *hSessionHandle,DEVICEINFO *pstDeviceInfo);

/*
原型：	
int SDF_GenerateRandom 
(
    void *hSessionHandle,
    unsigned int  uiLength,
    unsigned char *pucRandom
);
描述：	获取指定长度的随机数
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiLength[in]	    欲获取的随机数长度
	    pucRandom[out]	    缓冲区指针，用于存放获取的随机数
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_GenerateRandom
(
	void *hSessionHandle,
	unsigned int  uiLength,
	unsigned char *pucRandom
);

/*
原型：
int SDF_GetPrivateKeyAccessRight
(
    void *hSessionHandle,
    unsigned int  uiKeyIndex,
    unsigned char *pucPassword,
    unsigned int  uiPwdLength
);
描述：获取密码设备内部存储的指定索引私钥的使用权
参数：   hSessionHandle[in]
	    uiKeyIndex[in]
	    pucPassword[in]
	    uiPwdLength[in]
返回值： 0
	    非0
备注：	本规范涉及密码设备存储的密钥对索引值的的起始索引值为1，最大为n，密码设备的实际存储容量决定n值
*/
int SDF_GetPrivateKeyAccessRight
(
	void *hSessionHandle,
	unsigned int  uiKeyIndex,
	unsigned char *pucPassword,
	unsigned int  uiPwdLength
);

/*
原型：	
int SDF_ReleasePrivateKeyAccessRight 
(
    void *hSessionHandle,
    unsigned int  uiKeyIndex
);
描述：	释放密码设备存储的指定索引私钥的使用授权
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiKeyIndex[in]	密码设备存储私钥索引值
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_ReleasePrivateKeyAccessRight (void *hSessionHandle, unsigned int  uiKeyIndex);


/**********************************密钥管理类函数***********************************/
/*
原型：	
int SDF_ExportSignPublicKey_RSA
(
    void *hSessionHandle,
    unsigned int  uiKeyIndex,
    RSArefPublicKey *pucPublicKey
);
描述：	导出密码设备内部存储的指定索引位置的签名公钥
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiKeyIndex[in]	    密码设备存储的RSA密钥对索引值
	    pucPublicKey[out]	RSA公钥结构
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_ExportSignPublicKey_RSA
(
	void *hSessionHandle,
	unsigned int  uiKeyIndex,
	RSArefPublicKey *pucPublicKey
);

/*
原型：	
int SDF_ExportEncPublicKey_RSA
(
    void *hSessionHandle,
    unsigned int  uiKeyIndex,
    RSArefPublicKey *pucPublicKey
);
描述：	导出密码设备内部存储的指定索引位置的加密公钥
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiKeyIndex[in]	    密码设备存储的RSA密钥对索引值
	    pucPublicKey[out]	RSA公钥结构
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_ExportEncPublicKey_RSA
(
	void *hSessionHandle,
	unsigned int  uiKeyIndex,
	RSArefPublicKey *pucPublicKey
);

/*
原型：	
int SDF_GenerateKeyPair_RSA
(
    void *hSessionHandle,
    unsigned int  uiKeyBits,
    RSArefPublicKey *pucPublicKey,
    RSArefPrivateKey *pucPrivateKey
);
描述：	请求密码设备产生指定模长的RSA密钥对
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiKeyBits[in]	    指定密钥模长
	    pucPublicKey[out]	RSA公钥结构
	    pucPrivateKey[out]	RSA私钥结构
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_GenerateKeyPair_RSA
(
	void *hSessionHandle,
	unsigned int  uiKeyBits,
	RSArefPublicKey *pucPublicKey,
	RSArefPrivateKey *pucPrivateKey
);

/*
原型：	
int SDF_GenerateKeyWithIPK_RSA 
(
    void *hSessionHandle,
    unsigned int uiIPKIndex,
    unsigned int uiKeyBits,
    unsigned char *pucKey,
    unsigned int *puiKeyLength,
    void **phKeyHandle
);
描述：	生成会话密钥并用指定索引的内部加密公钥加密输出，同时返回密钥句柄
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiIPKIndex[in]	    密码设备内部存储公钥的索引值
	    uiKeyBits[in]	    指定产生的会话密钥长度
	    pucKey[out]	        缓冲区指针，用于存放返回的密钥密文
	    puiKeyLength[out]	返回的密钥密文长度
	    phKeyHandle[out]	返回的密钥句柄
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	公钥加密数据时填充方式按照PKCS#1 v1.5的要求进行；返回的密钥不包含IV部分。
*/
int SDF_GenerateKeyWithIPK_RSA
(
	void *hSessionHandle,
	unsigned int uiIPKIndex,
	unsigned int uiKeyBits,
	unsigned char *pucKey,
	unsigned int *puiKeyLength,
	void **phKeyHandle
);

/*
原型：	
int SDF_GenerateKeyWithEPK_RSA 
(
    void *hSessionHandle,
    unsigned int uiKeyBits,
    RSArefPublicKey *pucPublicKey,
    unsigned char *pucKey,
    unsigned int *puiKeyLength,
    void **phKeyHandle
);
描述：	生成会话密钥并用外部公钥加密输出，同时返回密钥句柄
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiKeyBits[in]	    指定产生的会话密钥长度
	    pucPublicKey[in]	输入的外部RSA公钥结构
	    pucKey[out]	        缓冲区指针，用于存放返回的密钥密文
	    puiKeyLength[out]	返回的密钥密文长度
	    phKeyHandle[out]	返回的密钥句柄
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	公钥加密数据时填充方式按照PKCS#1 v1.5的要求进行；返回的密钥不包含IV部分。
*/
int SDF_GenerateKeyWithEPK_RSA
(
	void *hSessionHandle,
	unsigned int uiKeyBits,
	RSArefPublicKey *pucPublicKey,
	unsigned char *pucKey,
	unsigned int *puiKeyLength,
	void **phKeyHandle
);

/*
原型：	
int SDF_ImportKeyWithISK_RSA 
(
    void *hSessionHandle,
    unsigned int uiISKIndex,
    unsigned char *pucKey,
    unsigned int *puiKeyLength,
    void **phKeyHandle
);
描述：	导入会话密钥并用内部私钥解密，同时返回密钥句柄
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiISKIndex[in]	    密码设备内部存储加密私钥的索引值，对应于加密时的公钥
	    pucKey[in]	        缓冲区指针，用于存放输入的密钥密文
	    puiKeyLength[in]	输入的密钥密文长度
	    phKeyHandle[out]	返回的密钥句柄
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	填充方式与公钥加密时相同。
*/
int SDF_ImportKeyWithISK_RSA
(
	void *hSessionHandle,
	unsigned int uiISKIndex,
	unsigned char *pucKey,
	unsigned int uiKeyLength,
	void **phKeyHandle
);

/*
原型：
int SDF_ExchangeDigitEnvelopeBaseOnRSA
(
    void *hSessionHandle,
    unsigned int  uiKeyIndex,
    RSArefPublicKey *pucPublicKey,
    unsigned char *pucDEInput,
    unsigned int  uiDELength,
    unsigned char *pucDEOutput,
    unsigned int  *puiDELength
);
描述：	将由内部加密公钥加密的会话密钥转换为由外部指定的公钥加密，可用于数字信封转换。
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiKeyIndex[in]	    密码设备存储的内部RSA密钥对索引值
	    pucPublicKey[in]	外部RSA公钥结构
	    pucDEInput[in]	    缓冲区指针，用于存放输入的会话密钥密文
	    uiDELength[in]	    输入的会话密钥密文长度
	    pucDEOutput[out]	缓冲区指针，用于存放输出的会话密钥密文
	    puiDELength[out]	输出的会话密钥密文长度
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_ExchangeDigitEnvelopeBaseOnRSA
(
	void *hSessionHandle,
	unsigned int  uiKeyIndex,
	RSArefPublicKey *pucPublicKey,
	unsigned char *pucDEInput,
	unsigned int  uiDELength,
	unsigned char *pucDEOutput,
	unsigned int  *puiDELength
);

/*
原型:
int SDF_ExportSignPublicKey_ECC
(
    void *hSessionHandle,
    unsigned int  uiKeyIndex,
    ECCrefPublicKey *pucPublicKey
);
描述：	导出密码设备内部存储的指定索引位置的签名公钥
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiKeyIndex[in]	    密码设备存储的ECC密钥对索引值
	    pucPublicKey[out]	ECC公钥结构
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_ExportSignPublicKey_ECC
(
	void *hSessionHandle,
	unsigned int  uiKeyIndex,
	ECCrefPublicKey *pucPublicKey
);

/*
原型：	
int SDF_ExportEncPublicKey_ECC
(
    void *hSessionHandle,
    unsigned int  uiKeyIndex,
    ECCrefPublicKey *pucPublicKey
);
描述：	导出密码设备内部存储的指定索引位置的加密公钥
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiKeyIndex[in]	    密码设备存储的ECC密钥对索引值
	    pucPublicKey[out]	ECC公钥结构
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_ExportEncPublicKey_ECC
(
	void *hSessionHandle,
	unsigned int  uiKeyIndex,
	ECCrefPublicKey *pucPublicKey
);

/*
原型：	
int SDF_GenerateKeyPair_ECC
(
    void *hSessionHandle,
    unsigned int  uiAlgID,
    unsigned int  uiKeyBits,
    ECCrefPublicKey *pucPublicKey,
    ECCrefPrivateKey *pucPrivateKey
);
描述：	请求密码设备产生指定类型和模长的ECC密钥对
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiAlgID[in]	指定算法标识
	    uiKeyBits [in]	指定密钥长度
	    pucPublicKey[out]	ECC公钥结构
	    pucPrivateKey[out]	ECC私钥结构
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_GenerateKeyPair_ECC
(
	void *hSessionHandle,
	unsigned int  uiAlgID,
	unsigned int  uiKeyBits,
	ECCrefPublicKey *pucPublicKey,
	ECCrefPrivateKey *pucPrivateKey
);

/*
原型：	
int SDF_GenerateKeyWithIPK_ECC 
(
    void *hSessionHandle,
    unsigned int uiIPKIndex,
    unsigned int uiKeyBits,
    ECCCipher *pucKey,
    void **phKeyHandle
);
描述：	生成会话密钥并用指定索引的内部ECC加密公钥加密输出，同时返回密钥句柄
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiIPKIndex[in]	    密码设备内部存储公钥的索引值
	    uiKeyBits[in]	    指定产生的会话密钥长度
	    pucKey[out]	        缓冲区指针，用于存放返回的密钥密文
	    phKeyHandle[out]	返回的密钥句柄
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	返回的密钥不包含IV部分。
*/
int SDF_GenerateKeyWithIPK_ECC
(
	void *hSessionHandle,
	unsigned int uiIPKIndex,
	unsigned int uiKeyBits,
	ECCCipher *pucKey,
	void **phKeyHandle
);

/*
原型：	
int SDF_GenerateKeyWithEPK_ECC 
(
    void *hSessionHandle,
    unsigned int uiKeyBits,
    unsigned int  uiAlgID,
    ECCrefPublicKey *pucPublicKey,
    ECCCipher *pucKey,
    void **phKeyHandle
);
描述：	生成会话密钥并用外部ECC公钥加密输出，同时返回密钥句柄
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiKeyBits[in]	    指定产生的会话密钥长度
	    uiAlgID[in]	        外部ECC公钥的算法标识
	    pucPublicKey[in]	输入的外部ECC公钥结构
	    pucKey[out]	        缓冲区指针，用于存放返回的密钥密文
	    phKeyHandle[out]	返回的密钥句柄
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	返回的密钥不包含IV部分。
*/
int SDF_GenerateKeyWithEPK_ECC
(
	void *hSessionHandle,
	unsigned int uiKeyBits,
	unsigned int  uiAlgID,
	ECCrefPublicKey *pucPublicKey,
	ECCCipher *pucKey,
	void **phKeyHandle
);


/*
原型：	
int SDF_ImportKeyWithISK_ECC 
(
    void *hSessionHandle,
    unsigned int uiISKIndex,
    ECCCipher *pucKey,
    void **phKeyHandle
);
描述：	导入会话密钥并用内部ECC加密私钥解密，同时返回密钥句柄
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiISKIndex[in]	    密码设备内部存储加密私钥的索引值，对应于加密时的公钥
	    pucKey[in]	        缓冲区指针，用于存放输入的密钥密文
	    phKeyHandle[out]	返回的密钥句柄
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_ImportKeyWithISK_ECC
(
	void *hSessionHandle,
	unsigned int uiISKIndex,
	ECCCipher *pucKey,
	void **phKeyHandle
);

/*
原型：	
int SDF_GenerateAgreementDataWithECC 
(
    void *hSessionHandle,
    unsigned int uiISKIndex,
    unsigned int uiKeyBits,
    unsigned char *pucSponsorID,
    unsigned int uiSponsorIDLength,
    ECCrefPublicKey  *pucSponsorPublicKey,
    ECCrefPublicKey  *pucSponsorTmpPublicKey,
    void **phAgreementHandle
);
描述：	使用ECC密钥协商算法，为计算会话密钥而产生协商参数，同时返回指定索引位置的ECC公钥、临时ECC密钥对的公钥及协商句柄。
参数：	hSessionHandle[in]	    与设备建立的会话句柄
	    uiISKIndex[in]	        密码设备内部存储加密私钥的索引值，该私钥用于参与密钥协商
	    uiKeyBits[in]	        要求协商的密钥长度
	    pucSponsorID[in]	    参与密钥协商的发起方ID值
	    uiSponsorIDLength[in]	发起方ID长度
	    pucSelfPublicKey[out]	返回的发起方ECC公钥结构
	    pucSelfTmpPublicKey[out]返回的发起方临时ECC公钥结构
	    phAgreementHandle[out]	返回的协商句柄，用于计算协商密钥
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	为协商会话密钥，协商的发起方应首先调用本函数。
如果在具体的应用中，协商双方没有统一分配的ID，可以将ID设定为常量。
*/
int SDF_GenerateAgreementDataWithECC
(
	void *hSessionHandle,
	unsigned int uiISKIndex,
	unsigned int uiKeyBits,
	unsigned char *pucSponsorID,
	unsigned int uiSponsorIDLength,
	ECCrefPublicKey  *pucSponsorPublicKey,
	ECCrefPublicKey  *pucSponsorTmpPublicKey,
	void **phAgreementHandle
);

/*
原型：	
int SDF_GenerateKeyWithECC 
(
    void *hSessionHandle,
    unsigned char *pucResponseID,
    unsigned int uiResponseIDLength，
    ECCrefPublicKey *pucResponsePublicKey,
    ECCrefPublicKey *pucResponseTmpPublicKey,
    void *hAgreementHandle,
    void **phKeyHandle
);
描述：	使用ECC密钥协商算法，使用自身协商句柄和响应方的协商参数计算会话密钥，同时返回会话密钥句柄。
参数：	hSessionHandle[in]	        与设备建立的会话句柄
	    pucResponseID[in]	        外部输入的响应方ID值
	    uiResponseIDLength[in]	    外部输入的响应方ID长度
	    pucResponsePublicKey[in]	外部输入的响应方ECC公钥结构
	    pucResponseTmpPublicKey[in]	外部输入的响应方临时ECC公钥结构
	    hAgreementHandle[in]	    协商句柄，用于计算协商密钥
	    phKeyHandle[out]	        返回的密钥句柄
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	协商的发起方获得响应方的协商参数后调用本函数，计算会话密钥。
如果在具体的应用中，协商双方没有统一分配的ID，可以将ID设定为常量。
*/
int SDF_GenerateKeyWithECC
(
	void *hSessionHandle,
	unsigned char *pucResponseID,
	unsigned int uiResponseIDLength,
	ECCrefPublicKey *pucResponsePublicKey,
	ECCrefPublicKey *pucResponseTmpPublicKey,
	void *hAgreementHandle,
	void **phKeyHandle
);

/*
原型：	
int SDF_GenerateAgreementDataAndKeyWithECC 
(
    void *hSessionHandle,
    unsigned int uiISKIndex,
    unsigned int uiKeyBits,
    unsigned char *pucResponseID,
    unsigned int uiResponseIDLength,
    unsigned char *pucSponsorID,
    unsigned int uiSponsorIDLength,
    ECCrefPublicKey *pucSponsorPublicKey,
    ECCrefPublicKey *pucSponsorTmpPublicKey,
    ECCrefPublicKey  *pucResponsePublicKey,
    ECCrefPublicKey  *pucResponseTmpPublicKey,
    void **phKeyHandle
);
描述：	使用ECC密钥协商算法，产生协商参数并计算会话密钥，同时返回产生的协商参数和和密钥句柄。
参数：	hSessionHandle[in]	        与设备建立的会话句柄
	    uiISKIndex[in]	            密码设备内部存储加密私钥的索引值，该私钥用于参与密钥协商
	    uiKeyBits[in]	            协商后要求输出的密钥长度
	    pucResponseID[in]	        响应方ID值
	    uiResponseIDLength[in]	    响应方ID长度
	    pucSponsorID[in]	        发起方ID值
	    uiSponsorIDLength[in]	    发起方ID长度
	    pucSponsorPublicKey[in]	    外部输入的发起方ECC公钥结构
	    pucSponsorTmpPublicKey[in]	外部输入的发起方临时ECC公钥结构
	    pucResponsePublicKey[out]	返回的响应方ECC公钥结构
	    pucResponseTmpPublicKey[out]返回的响应方临时ECC公钥结构
	    phKeyHandle[out]	        返回的密钥句柄
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	本函数由响应方调用。
如果在具体的应用中，协商双方没有统一分配的ID，可以将ID设定为常量
*/
int SDF_GenerateAgreementDataAndKeyWithECC
(
	void *hSessionHandle,
	unsigned int uiISKIndex,
	unsigned int uiKeyBits,
	unsigned char *pucResponseID,
	unsigned int uiResponseIDLength,
	unsigned char *pucSponsorID,
	unsigned int uiSponsorIDLength,
	ECCrefPublicKey *pucSponsorPublicKey,
	ECCrefPublicKey *pucSponsorTmpPublicKey,
	ECCrefPublicKey  *pucResponsePublicKey,
	ECCrefPublicKey  *pucResponseTmpPublicKey,
	void **phKeyHandle
);

/*
原型：
int SDF_ExchangeDigitEnvelopeBaseOnECC
(
    void *hSessionHandle,
    unsigned int  uiKeyIndex,
    unsigned int  uiAlgID,
    ECCrefPublicKey *pucPublicKey,
    ECCCipher *pucEncDataIn,
    ECCCipher *pucEncDataOut
);
描述：	将由内部加密公钥加密的会话密钥转换为由外部指定的公钥加密，可用于数字信封转换。
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiKeyIndex[in]	    密码设备存储的ECC密钥对索引值
	    uiAlgID[in]	        外部ECC公钥的算法标识
	    pucPublicKey[in]	外部ECC公钥结构
	    pucEncDataIn[in]	缓冲区指针，用于存放输入的会话密钥密文
	    pucEncDataOut[out]	缓冲区指针，用于存放输出的会话密钥密文
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_ExchangeDigitEnvelopeBaseOnECC
(
	void *hSessionHandle,
	unsigned int  uiKeyIndex,
	unsigned int  uiAlgID,
	ECCrefPublicKey *pucPublicKey,
	ECCCipher *pucEncDataIn,
	ECCCipher *pucEncDataOut
);

/*
原型：	
int SDF_GenerateKeyWithKEK 
(
    void *hSessionHandle,
    unsigned int uiKeyBits,
    unsigned int  uiAlgID,
    unsigned int uiKEKIndex,
    unsigned char *pucKey,
    unsigned int *puiKeyLength,
    void **phKeyHandle
);
描述：	生成会话密钥并用密钥加密密钥加密输出，同时返回密钥句柄。
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiKeyBits[in]	    指定产生的会话密钥长度
	    uiAlgID[in]	        算法标识，指定对称加密算法
	    uiKEKIndex[in]	    密码设备内部存储密钥加密密钥的索引值
	    pucKey[out]	        缓冲区指针，用于存放返回的密钥密文
	    puiKeyLength[out]	返回的密钥密文长度
	    phKeyHandle[out]	返回的密钥句柄
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	加密模式使用ECB模式。
*/
int SDF_GenerateKeyWithKEK
(
	void *hSessionHandle,
	unsigned int uiKeyBits,
	unsigned int  uiAlgID,
	unsigned int uiKEKIndex,
	unsigned char *pucKey,
	unsigned int *puiKeyLength,
	void **phKeyHandle
);

/*
原型：	
int SDF_ImportKeyWithKEK 
(
    void *hSessionHandle,
    unsigned int  uiAlgID,
    unsigned int uiKEKIndex,
    unsigned char *pucKey,
    unsigned int *puiKeyLength,
    void **phKeyHandle
);
描述：	导入会话密钥并用密钥加密密钥解密，同时返回会话密钥句柄。
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiAlgID[in]	        算法标识，指定对称加密算法
	    uiKEKIndex[in]	    密码设备内部存储密钥加密密钥的索引值
	    pucKey[in]	        缓冲区指针，用于存放输入的密钥密文
	    puiKeyLength[in]	输入的密钥密文长度
	    phKeyHandle[out]	返回的密钥句柄
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	加密模式使用ECB模式。
*/
int SDF_ImportKeyWithKEK
(
	void *hSessionHandle,
	unsigned int  uiAlgID,
	unsigned int uiKEKIndex,
	unsigned char *pucKey,
	unsigned int puiKeyLength,
	void **phKeyHandle
);

/*
原型：	
int SDF_GenerateKeywithIKE
(
	void *hSessionHandle,
	unsigned char *pucSponsorNonce,
	unsigned int uiSponsorNonceLength,
	unsigned char *pucResponseNonce,
	unsigned int uiRespnseNonceLength,
	unsigned char *pucSponsorCookie,
	unsigned int uiSponsorCookieLength,
	unsigned char *pucResponseCookie,
	unsigned int uiResponseCookieLength,
	unsigned int uiPrfAlgID,
	unsigned int uiKeyBitsD,
	void **phKeyHandleD,
	unsigned int uiKeyBitsA,
	void **phKeyHandleA,
	unsigned int uiKeyBitsE,
	void **phKeyHandleE
);
描述：	计算IKE工作密钥
使用IKE一阶段（主模式）交换得到的密钥计算参数计算IKE工作密钥，同时返回工作密钥句柄
参数：	hSessionHandle[in]	        与设备建立的会话句柄
		pucSponsorNonce[in]			发起方nonce载荷主体
		uiSponsorNonceLength[in]	发起方nonce载荷主体长度
		pucResponseNonce[in]		响应方nonce载荷主体
		uiResponseNonceLength[in]	响应方nonce载荷主体长度
		pucSponsorCookie[in]		发起方cookie
		uiSponsorCookieLength[in]	发起方cookie长度
		pucResponseCookie[in]		响应方cookie
		uiResponseCookieLength[in]	响应方cookie长度
		uiPrfAlgID[in]				PRF算法标识
		uiKeyBitsD[in]				SKEYID_d密钥长度
		phKeyHandleD[out]			返回的SKEYID_d密钥句柄
		uiKeyBitsA[in]				SKEYID_a密钥长度
		phKeyHandleA[out]			返回的SKEYID_a密钥句柄
		uiKeyBitsE[in]				SKEYID_e密钥长度
		phKeyHandleE[out]			返回的SKEYID_e密钥句柄
返回值： 0	成功
        非0	失败，返回错误代码
备注：	计算IKE工作密钥过程见GM/T 0022
*/

int SDF_GenerateKeywithIKE
(
	void *hSessionHandle,
	unsigned char *pucSponsorNonce,
	unsigned int uiSponsorNonceLength,
	unsigned char *pucResponseNonce,
	unsigned int uiResponseNonceLength,
	unsigned char *pucSponsorCookie,
	unsigned int uiSponsorCookieLength,
	unsigned char *pucResponseCookie,
	unsigned int uiResponseCookieLength,
	unsigned int uiPrfAlgID,
	unsigned int uiKeyBitsD,
	void **phKeyHandleD,
	unsigned int uiKeyBitsA,
	void **phKeyHandleA,
	unsigned int uiKeyBitsE,
	void **phKeyHandleE
);

/*
原型：
int SDF_GenerateKeywithEPK_IKE
(
	void *hSessionHandle,
	unsigned char *pucSponsorNonce,
	unsigned int uiSponsorNonceLength,
	unsigned char *pucResponseNonce,
	unsigned int uiRespnseNonceLength,
	unsigned char *pucSponsorCookie,
	unsigned int uiSponsorCookieLength,
	unsigned char *pucResponseCookie,
	unsigned int uiResponseCookieLength,
	unsigned int uiPrfAlgID,
	unsigned int uiEccAlgID,
	ECCrefPublicKey *pucPublicKey,
	unsigned int uiKeyBitsD,
	ECCCipher *pucKeyD,
	void **phKeyHandleD,
	unsigned int uiKeyBitsA,
	ECCCipher *pucKeyA,
	void **phKeyHandleA,
	unsigned int uiKeyBitsE,
	ECCCipher *pucKeyE,
	void **phKeyHandleE
);
描述：	计算IKE工作密钥并用外部ECC公钥加密输出
使用IKE一阶段（主模式）交换得到的密钥计算参数计算IKE工作密钥，同时返回工作密钥句柄
参数：	hSessionHandle[in]	        与设备建立的会话句柄
		pucSponsorNonce[in]			发起方nonce载荷主体
		uiSponsorNonceLength[in]	发起方nonce载荷主体长度
		pucResponseNonce[in]		响应方nonce载荷主体
		uiResponseNonceLength[in]	响应方nonce载荷主体长度
		pucSponsorCookie[in]		发起方cookie
		uiSponsorCookieLength[in]	发起方cookie长度
		pucResponseCookie[in]		响应方cookie
		uiResponseCookieLength[in]	响应方cookie长度
		uiPrfAlgID[in]				PRF算法标识
		uiEccAlgID[in]				外部ECC公钥的算法标识
		pucPublicKey[in]			输入的外部ECC公钥结构
		uiKeyBitsD[in]				SKEYID_d密钥长度
		pucKeyD[out]				缓冲区指针，用于存放返回的SKEYID_d密钥密文
		phKeyHandleD[out]			返回的SKEYID_d密钥句柄
		uiKeyBitsA[in]				SKEYID_a密钥长度
		pucKeyA[out]				缓冲区指针，用于存放返回的SKEYID_a密钥密文
		phKeyHandleA[out]			返回的SKEYID_a密钥句柄
		uiKeyBitsE[in]				SKEYID_e密钥长度
		pucKeyE[out]				缓冲区指针，用于存放返回的SKEYID_e密钥密文
		phKeyHandleE[out]			返回的SKEYID_e密钥句柄
返回值： 0	成功
        非0	失败，返回错误代码
备注：	计算IKE工作密钥过程见GM/T 0022
*/

int SDF_GenerateKeywithEPK_IKE
(
	void *hSessionHandle,
	unsigned char *pucSponsorNonce,
	unsigned int uiSponsorNonceLength,
	unsigned char *pucResponseNonce,
	unsigned int uiResponseNonceLength,
	unsigned char *pucSponsorCookie,
	unsigned int uiSponsorCookieLength,
	unsigned char *pucResponseCookie,
	unsigned int uiResponseCookieLength,
	unsigned int uiPrfAlgID,
	unsigned int uiEccAlgID,
	ECCrefPublicKey *pucPublicKey,
	unsigned int uiKeyBitsD,
	ECCCipher *pucKeyD,
	void **phKeyHandleD,
	unsigned int uiKeyBitsA,
	ECCCipher *pucKeyA,
	void **phKeyHandleA,
	unsigned int uiKeyBitsE,
	ECCCipher *pucKeyE,
	void **phKeyHandleE
);

/*
原型：
int SDF_GenerateKeywithIPSEC
(
	void *hSessionHandle,
	unsigned char *pucProtocolID,
	unsigned int uiProtocolIDLength,
	unsigned char *pucSpi,
	unsigned int uiSpiLength,
	unsigned char *pucSponsorNonce,
	unsigned int uiSponsorNonceLength,
	unsigned char *pucResponseNonce,
	unsigned int uiResponseNonceLength,
	void *phKeyHandle,
	unsigned int uiPrfAlgID,
	unsigned int uiKeyBitsEnc,
	void **phKeyHandleEnc,
	unsigned int uiKeyBitsMac,
	void **phKeyHandleMac
);
描述：	计算IPSEC会话密钥
使用IKE二阶段（快速模式）交换得到的密钥计算参数计算IPSEC会话密钥，同时返回会话密钥句柄
参数：	hSessionHandle[in]	        与设备建立的会话句柄
		pucProtocolID[in]			协议ID
		uiProtocolIDLength[in]		协议ID长度
		pucSpi[in]					安全参数索引SPI
		uiSpiLength[in]				安全参数索引SPI长度
		pucSponsorNonce[in]			发起方nonce载荷主体
		uiSponsorNonceLength[in]	发起方nonce载荷主体长度
		pucResponseNonce[in]		响应方nonce载荷主体
		uiResponseNonceLength[in]	响应方nonce载荷主体长度
		phKeyHandle[in]				输入的SKEYID_d密钥句柄
		uiPrfAlgID[in]				PRF算法标识
		uiKeyBitsEnc[in]			加密密钥长度
		phKeyHandleEnc[out]			返回的加密密钥句柄
		uiKeyBitsMac[in]			杂凑密钥长度
		phKeyHandleMac[out]			返回的杂凑密钥句柄

返回值： 0	成功
        非0	失败，返回错误代码
备注：	计算IKE工作密钥过程见GM/T 0022
*/
int SDF_GenerateKeywithIPSEC
(
	void *hSessionHandle,
	unsigned char *pucProtocolID,
	unsigned int uiProtocolIDLength,
	unsigned char *pucSpi,
	unsigned int uiSpiLength,
	unsigned char *pucSponsorNonce,
	unsigned int uiSponsorNonceLength,
	unsigned char *pucResponseNonce,
	unsigned int uiResponseNonceLength,
	void *phKeyHandle,
	unsigned int uiPrfAlgID,
	unsigned int uiKeyBitsEnc,
	void **phKeyHandleEnc,
	unsigned int uiKeyBitsMac,
	void **phKeyHandleMac
);

/*
原型：
int SDF_GenerateKeywithEPK_IPSEC
(
	void *hSessionHandle,
	unsigned char *pucProtocolID,
	unsigned int uiProtocolIDLength,
	unsigned char *pucSpi,
	unsigned int uiSpiLength,
	unsigned char *pucSponsorNonce,
	unsigned int uiSponsorNonceLength,
	unsigned char *pucResponseNonce,
	unsigned int uiResponseNonceLength,
	void *phKeyHandle,
	unsigned int uiPrfAlgID,
	unsigned int uiEccAlgID,
	ECCrefPublicKey *pucPublicKey,
	unsigned int uiKeyBitsEnc,
	ECCCipher *pucKeyEnc,
	void **phKeyHandleEnc,
	unsigned int uiKeyBitsMac,
	ECCCipher *pucKeyMac,
	void **phKeyHandleMac
);
描述：	计算IPSEC会话密钥并用外部ECC公钥加密输出
使用IKE二阶段（快速模式）交换得到的密钥计算参数计算IPSEC会话密钥，同时返回会话密钥句柄
参数：	hSessionHandle[in]	        与设备建立的会话句柄
		pucProtocolID[in]			协议ID
		uiProtocolIDLength[in]		协议ID长度
		pucSpi[in]					安全参数索引SPI
		uiSpiLength[in]				安全参数索引SPI长度
		pucSponsorNonce[in]			发起方nonce载荷主体
		uiSponsorNonceLength[in]	发起方nonce载荷主体长度
		pucResponseNonce[in]		响应方nonce载荷主体
		uiResponseNonceLength[in]	响应方nonce载荷主体长度
		phKeyHandle[in]				输入的SKEYID_d密钥句柄
		uiPrfAlgID[in]				PRF算法标识
		uiEccAlgID[in]				外部ECC公钥算法标识
		pucPublicKey[in]			输入的外部ECC公钥结构
		uiKeyBitsEnc[in]			加密密钥长度
		pucKeyEnc[out]				缓冲区指针，用于存放返回的加密密钥密文
		phKeyHandleEnc[out]			返回的加密密钥句柄
		uiKeyBitsMac[in]			杂凑密钥长度
		pucKeyMac[out]				缓冲区指针，用于存放返回的杂凑密钥密文
		phKeyHandleMac[out]			返回的杂凑密钥句柄

返回值： 0	成功
        非0	失败，返回错误代码
备注：	计算IKE工作密钥过程见GM/T 0022
*/
int SDF_GenerateKeywithEPK_IPSEC
(
	void *hSessionHandle,
	unsigned char *pucProtocolID,
	unsigned int uiProtocolIDLength,
	unsigned char *pucSpi,
	unsigned int uiSpiLength,
	unsigned char *pucSponsorNonce,
	unsigned int uiSponsorNonceLength,
	unsigned char *pucResponseNonce,
	unsigned int uiResponseNonceLength,
	void *phKeyHandle,
	unsigned int uiPrfAlgID,
	unsigned int uiEccAlgID,
	ECCrefPublicKey *pucPublicKey,
	unsigned int uiKeyBitsEnc,
	ECCCipher *pucKeyEnc,
	void **phKeyHandleEnc,
	unsigned int uiKeyBitsMac,
	ECCCipher *pucKeyMac,
	void **phKeyHandleMac
);


/*
原型：
int SDF_GenerateKeywithSSL
(
	void *hSessionHandle,
	unsigned char *pucKeyPreMaster,
	unsigned int uiKeyPreMasterLength,
	unsigned char *pucClientRandom,
	unsigned int uiClientRandomLength,
	unsigned char *pucServerRandom,
	unsigned int uiServerRandomLength,
	unsigned int uiPrfAlgID,
	unsigned int uiKeyBitsClientMac,
	void **phKeyHandleClientMac,
	unsigned int uiKeyBitsServerMac,
	void **phKeyHandleServerMac,
	unsigned int uiKeyBitsClientEnc,
	void **phKeyHandleClientEnc,
	unsigned int uiKeyBitsServerEnc,
	void **phKeyHandleServerEnc
);
描述：	计算ssl工作密钥
使用ssl握手协议得到的密钥计算参数计算ssl工作密钥，同时返回工作密钥句柄
参数：	hSessionHandle[in]	        与设备建立的会话句柄
		pucKeyPreMaster[in]			预主密钥pre_master_secret
		uiKeyPreMasterLength[in]	预主密钥长度
		pucClientRandom[in]			客户端随机数
		uiClientRandomLength[in]	客户端随机数长度
		pucServerRandom[in]			服务端随机数
		uiServerRandomLength[in]	服务端随机数长度
		uiPrfAlgID[in]				PRF算法标识
		uiKeyBitsClientMac[in]		客户端杂凑密钥长度
		phKeyHandleClientMac[out]	返回的客户端杂凑密钥句柄
		uiKeyBitsServerMac[in]		服务端杂凑密钥长度
		phKeyHandleServerMac[out]	返回的服务端杂凑密钥句柄
		uiKeyBitsClientEnc[in]		客户端加密密钥长度
		phKeyHandleClientEnc[out]	返回的客户端加密密钥句柄
		uiKeyBitsServerEnc[in]		服务端加密密钥长度
		phKeyHandleServerEnc[out]	返回的服务端加密密钥句柄

返回值： 0	成功
        非0	失败，返回错误代码
备注：	计算ssl工作密钥过程见GM/T 0024
*/
int SDF_GenerateKeywithSSL
(
	void *hSessionHandle,
	unsigned char *pucKeyPreMaster,
	unsigned int uiKeyPreMasterLength,
	unsigned char *pucClientRandom,
	unsigned int uiClientRandomLength,
	unsigned char *pucServerRandom,
	unsigned int uiServerRandomLength,
	unsigned int uiPrfAlgID,
	unsigned int uiKeyBitsClientMac,
	void **phKeyHandleClientMac,
	unsigned int uiKeyBitsServerMac,
	void **phKeyHandleServerMac,
	unsigned int uiKeyBitsClientEnc,
	void **phKeyHandleClientEnc,
	unsigned int uiKeyBitsServerEnc,
	void **phKeyHandleServerEnc
);

/*
原型：
int SDF_GenerateKeywithEPK_SSL
(
	void *hSessionHandle,
	unsigned char *pucKeyPreMaster,
	unsigned int uiKeyPreMasterLength,
	unsigned char *pucClientRandom,
	unsigned int uiClientRandomLength,
	unsigned char *pucServerRandom,
	unsigned int uiServerRandomLength,
	unsigned int uiPrfAlgID,
	unsigned int uiEccAlgID,
	ECCrefPublicKey *pucPublicKey,
	unsigned int uiKeyBitsClientMac,
	ECCCipher *pucKeyClientMac,
	void **phKeyHandleClientMac,
	unsigned int uiKeyBitsServerMac,
	ECCCipher *pucKeyServerMac,
	void **phKeyHandleServerMac,
	unsigned int uiKeyBitsClientEnc,
	ECCCipher *pucKeyClientEnc,
	void **phKeyHandleClientEnc,
	unsigned int uiKeyBitsServerEnc,
	ECCCipher *pucKeyServerEnc,
	void **phKeyHandleServerEnc
);
描述：	计算ssl工作密钥并用外部ECC公钥加密输出
使用ssl握手协议得到的密钥计算参数计算ssl工作密钥，并用外部ECC公钥加密输出，同时返回工作密钥句柄
参数：	hSessionHandle[in]	        与设备建立的会话句柄
		pucKeyPreMaster[in]			预主密钥pre_master_secret
		uiKeyPreMasterLength[in]	预主密钥长度
		pucClientRandom[in]			客户端随机数
		uiClientRandomLength[in]	客户端随机数长度
		pucServerRandom[in]			服务端随机数
		uiServerRandomLength[in]	服务端随机数长度
		uiPrfAlgID[in]				PRF算法标识
		uiEccAlgID[in]				外部ECC公钥算法标识
		pucPublicKey[in]			输入的外部ECC公钥结构
		uiKeyBitsClientMac[in]		客户端杂凑密钥长度
		pucKeyClientMac[out]		缓冲区指针，用于存放返回的客户端杂凑密钥
		phKeyHandleClientMac[out]	返回的客户端杂凑密钥句柄
		uiKeyBitsServerMac[in]		服务端杂凑密钥长度
		pucKeyServerMac[out]		缓冲区指针，用于存放返回的服务端杂凑密钥
		phKeyHandleServerMac[out]	返回的服务端杂凑密钥句柄
		uiKeyBitsClientEnc[in]		客户端加密密钥长度
		pucKeyClientEnc[out]		缓冲区指针，用于存放返回的客户端加密密钥
		phKeyHandleClientEnc[out]	返回的客户端加密密钥句柄
		uiKeyBitsServerEnc[in]		服务端加密密钥长度
		pucKeyServerEnc[out]		缓冲区指针，用于存放返回的服务端加密密钥
		phKeyHandleServerEnc[out]	返回的服务端加密密钥句柄

返回值： 0	成功
        非0	失败，返回错误代码
备注：	计算ssl工作密钥过程见GM/T 0024
*/
int SDF_GenerateKeywithEPK_SSL
(
	void *hSessionHandle,
	unsigned char *pucKeyPreMaster,
	unsigned int uiKeyPreMasterLength,
	unsigned char *pucClientRandom,
	unsigned int uiClientRandomLength,
	unsigned char *pucServerRandom,
	unsigned int uiServerRandomLength,
	unsigned int uiPrfAlgID,
	unsigned int uiEccAlgID,
	ECCrefPublicKey *pucPublicKey,
	unsigned int uiKeyBitsClientMac,
	ECCCipher *pucKeyClientMac,
	void **phKeyHandleClientMac,
	unsigned int uiKeyBitsServerMac,
	ECCCipher *pucKeyServerMac,
	void **phKeyHandleServerMac,
	unsigned int uiKeyBitsClientEnc,
	ECCCipher *pucKeyClientEnc,
	void **phKeyHandleClientEnc,
	unsigned int uiKeyBitsServerEnc,
	ECCCipher *pucKeyServerEnc,
	void **phKeyHandleServerEnc
);


/*
原型：
int SDF_GenerateKeywithECDHE_SSL
(
	void *hSessionHandle,
	void *phKeyHandlePreMaster,
	unsigned char *pucClientRandom,
	unsigned int uiClientRandomLength,
	unsigned char *pucServerRandom,
	unsigned int uiServerRandomLength,
	unsigned int uiPrfAlgID,
	unsigned int uiKeyBitsClientMac,
	void **phKeyHandleClientMac,
	unsigned int uiKeyBitsServerMac,
	void **phKeyHandleServerMac,
	unsigned int uiKeyBitsClientEnc,
	void **phKeyHandleClientEnc,
	unsigned int uiKeyBitsServerEnc,
	void **phKeyHandleServerEnc
);
描述：	计算ssl工作密钥(ECDHE)
使用ssl握手协议得到的密钥计算参数计算ssl工作密钥，同时返回工作密钥句柄
参数：	hSessionHandle[in]	        与设备建立的会话句柄
		phKeyHandlePreMaster[in]	预主密钥pre_master_secret密钥句柄
		pucClientRandom[in]			客户端随机数
		uiClientRandomLength[in]	客户端随机数长度
		pucServerRandom[in]			服务端随机数
		uiServerRandomLength[in]	服务端随机数长度
		uiPrfAlgID[in]				PRF算法标识
		uiKeyBitsClientMac[in]		客户端杂凑密钥长度
		phKeyHandleClientMac[out]	返回的客户端杂凑密钥句柄
		uiKeyBitsServerMac[in]		服务端杂凑密钥长度
		phKeyHandleServerMac[out]	返回的服务端杂凑密钥句柄
		uiKeyBitsClientEnc[in]		客户端加密密钥长度
		phKeyHandleClientEnc[out]	返回的客户端加密密钥句柄
		uiKeyBitsServerEnc[in]		服务端加密密钥长度
		phKeyHandleServerEnc[out]	返回的服务端加密密钥句柄

返回值： 0	成功
        非0	失败，返回错误代码
备注：	计算ssl工作密钥过程见GM/T 0024
*/
int SDF_GenerateKeywithECDHE_SSL
(
	void *hSessionHandle,
	void *phKeyHandlePreMaster,
	unsigned char *pucClientRandom,
	unsigned int uiClientRandomLength,
	unsigned char *pucServerRandom,
	unsigned int uiServerRandomLength,
	unsigned int uiPrfAlgID,
	unsigned int uiKeyBitsClientMac,
	void **phKeyHandleClientMac,
	unsigned int uiKeyBitsServerMac,
	void **phKeyHandleServerMac,
	unsigned int uiKeyBitsClientEnc,
	void **phKeyHandleClientEnc,
	unsigned int uiKeyBitsServerEnc,
	void **phKeyHandleServerEnc
);

/*
原型：
int SDF_GenerateKeywithEPK_ECDHE_SSL
(
	void *hSessionHandle,
	void *phKeyHandlePreMaster,
	unsigned char *pucClientRandom,
	unsigned int uiClientRandomLength,
	unsigned char *pucServerRandom,
	unsigned int uiServerRandomLength,
	unsigned int uiPrfAlgID,
	unsigned int uiEccAlgID,
	ECCrefPublicKey *pucPublicKey,
	unsigned int uiKeyBitsClientMac,
	ECCCipher *pucKeyClientMac,
	void **phKeyHandleClientMac,
	unsigned int uiKeyBitsServerMac,
	ECCCipher *pucKeyServerMac,
	void **phKeyHandleServerMac,
	unsigned int uiKeyBitsClientEnc,
	ECCCipher *pucKeyClientEnc,
	void **phKeyHandleClientEnc,
	unsigned int uiKeyBitsServerEnc,
	ECCCipher *pucKeyServerEnc,
	void **phKeyHandleServerEnc
);
描述：	计算ssl工作密钥并用外部ECC公钥加密输出(ECDHE)
使用ssl握手协议得到的密钥计算参数计算ssl工作密钥，并用外部ECC公钥加密输出同时返回工作密钥句柄
参数：	hSessionHandle[in]	        与设备建立的会话句柄
		phKeyHandlePreMaster[in]	预主密钥pre_master_secret密钥句柄
		pucClientRandom[in]			客户端随机数
		uiClientRandomLength[in]	客户端随机数长度
		pucServerRandom[in]			服务端随机数
		uiServerRandomLength[in]	服务端随机数长度
		uiPrfAlgID[in]				PRF算法标识
		uiEccAlgID[in]				外部ECC公钥算法标识
		pucPublicKey[in]			输入的外部ECC公钥结构
		uiKeyBitsClientMac[in]		客户端杂凑密钥长度
		pucKeyClientMac[out]		缓冲区指针，用于存放返回的客户端杂凑密钥
		phKeyHandleClientMac[out]	返回的客户端杂凑密钥句柄
		uiKeyBitsServerMac[in]		服务端杂凑密钥长度
		pucKeyServerMac[out]		缓冲区指针，用于存放返回的服务端杂凑密钥
		phKeyHandleServerMac[out]	返回的服务端杂凑密钥句柄
		uiKeyBitsClientEnc[in]		客户端加密密钥长度
		pucKeyClientEnc[out]		缓冲区指针，用于存放返回的客户端加密密钥
		phKeyHandleClientEnc[out]	返回的客户端加密密钥句柄
		uiKeyBitsServerEnc[in]		服务端加密密钥长度
		pucKeyServerEnc[out]		缓冲区指针，用于存放返回的服务端加密密钥
		phKeyHandleServerEnc[out]	返回的服务端加密密钥句柄

返回值： 0	成功
        非0	失败，返回错误代码
备注：	计算ssl工作密钥过程见GM/T 0024
*/
int SDF_GenerateKeywithEPK_ECDHE_SSL
(
	void *hSessionHandle,
	void *phKeyHandlePreMaster,
	unsigned char *pucClientRandom,
	unsigned int uiClientRandomLength,
	unsigned char *pucServerRandom,
	unsigned int uiServerRandomLength,
	unsigned int uiPrfAlgID,
	unsigned int uiEccAlgID,
	ECCrefPublicKey *pucPublicKey,
	unsigned int uiKeyBitsClientMac,
	ECCCipher *pucKeyClientMac,
	void **phKeyHandleClientMac,
	unsigned int uiKeyBitsServerMac,
	ECCCipher *pucKeyServerMac,
	void **phKeyHandleServerMac,
	unsigned int uiKeyBitsClientEnc,
	ECCCipher *pucKeyClientEnc,
	void **phKeyHandleClientEnc,
	unsigned int uiKeyBitsServerEnc,
	ECCCipher *pucKeyServerEnc,
	void **phKeyHandleServerEnc
);

/*
原型：
int SDF_InternalEncrypt_ECC(
	void *hSessionHandle,
	unsigned int uiISKIndex,
	unsigned int uiKeyUsage,
	unsigned char *pucData,
	unsigned int uiDataLength,
	ECCSignature *pucSignature
);
描述： 使用内部ECC 公钥对数据进行加密运算
参数：	hSessionHandle[in]  与设备建立的会话句柄
		uiISKIndex[in]      密码设备内部存储的ECC 公钥的索引值
		uiKeyUsage[in]      指定使用签名公钥还是加密公钥
		                    SGD_SM2_1：签名公钥
		                    SGD_SM2_3：加密公钥
		pucData[in]         缓冲区指针，用于存放外部输入的数据
		uiDataLength[in]    输入的数据长度
		pucSignature[in]    缓冲区指针，用于存放输入的签名值数据
返回值： 0 成功
        非0 失败，返回错误代码
备注：
*/
int SDF_InternalEncrypt_ECC
(
	void		  *hSessionHandle,
	unsigned int  uiISKIndex,
	unsigned int  uiKeyUsage,
	unsigned char *pucData,
	unsigned int  uiDataLength,
	ECCCipher	  *pucEncData
);

/*
原型：
int SDF_InternalDecrypt_ECC
(
    void *hSessionHandle,
    unsigned int uiISKIndex,
    unsigned int uiKeyUsage,
    unsigned char *pucData,
    unsigned int uiDataLength,
    ECCSignature *pucSignature
);
描述：   使用内部ECC 私钥对数据进行解密运算
参数：   hSessionHandle[in]  与设备建立的会话句柄
        uiISKIndex[in]      密码设备内部存储的ECC 私钥的索引值
        uiKeyUsage[in]      指定使用签名私钥还是加密私钥
                            SGD_SM2_1：签名私钥
                            SGD_SM2_3：加密私钥
        pucData[in]         缓冲区指针，用于存放外部输入的数据
        uiDataLength[in]    输入的数据长度
        pucSignature[out]   缓冲区指针，用于存放输出的签名值数据
返回值： 0 成功
        非0 失败，返回错误代码
备注：
*/
int SDF_InternalDecrypt_ECC
(
	void		  *hSessionHandle,
	unsigned int  uiISKIndex,
	unsigned int  uiKeyUsage,
	ECCCipher	  *pucEncData,
	unsigned char *pucData,
	unsigned int  *puiDataLength
);

/*
原型：	
int SDF_ImportKey 
(
    void *hSessionHandle,
    unsigned char *pucKey,
    unsigned int uiKeyLength,
    void **phKeyHandle
);
描述：	导入明文会话密钥，同时返回密钥句柄
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    pucKey[in]	        缓冲区指针，用于存放输入的密钥明文
	    puiKeyLength[in]	输入的密钥明文长度
	    phKeyHandle[out]	返回的密钥句柄
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_ImportKey
(
	void *hSessionHandle,
	unsigned char *pucKey,
	unsigned int uiKeyLength,
	void **phKeyHandle
);

/*
原型：	
int SDF_DestoryKey 
(
    void *hSessionHandle,
    void *hKeyHandle
);
描述：	销毁会话密钥，并释放为密钥句柄分配的内存等资源。
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    hKeyHandle[in]	    输入的密钥句柄
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	在对称算法运算完成后，应调用本函数销毁会话密钥。
*/
int SDF_DestroyKey (void *hSessionHandle, void *hKeyHandle);

//added by andy 2019.01.10 for sm9
/*
原型：	
int SDF_ImportEncKeyPair_SM9
(
	void *hSessionHandle,
	unsigned int uiMastKeyIndex,
	unsigned int uiMastPubKeyIndex,
	unsigned int uiKeyIndex,
	unsigned char *pucMastPassword,
	unsigned int uiMastPwdLength,
	unsigned char *pucPassword,
	unsigned int uiPwdLength,
	SM9PairEncEnvelopedKey *pucEnvelopedKey
);
描述：	导入用户的加密密钥对
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiMastKeyIndex[in]		密码设备存储的sm9加密主密钥对的索引值
		uiMastPubKeyIndex[in]	密码设备存储的sm9加密主公钥的索引值
		uiKeyIndex[in]			密码设备存储的sm9密钥对索引值
		pucMastPassword[in]		主公钥密钥导入口令
		uiMastPwdLength[in]		口令长度，不少于8字节
		pucPassword[in]			密钥对导入口令
		uiPwdLength[in]			口令长度，不少于8字节
		pucEnvelopedKey[in]		受保护的用户加密密钥对
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_ImportEncKeyPair_SM9
(
	void *hSessionHandle,
	unsigned int uiMastKeyIndex,
	unsigned int uiMastPubKeyIndex,
	unsigned int uiKeyIndex,
	unsigned char *pucMastPassword,
	unsigned int uiMastPwdLength,
	unsigned char *pucPassword,
	unsigned int uiPwdLength,
	SM9PairEncEnvelopedKey *pucEnvelopedKey
);
/*
原型：	
int SDF_ImportSignKeyPair_SM9
(
	void *hSessionHandle,
	unsigned int uiMastKeyIndex,
	unsigned int uiMastPubKeyIndex,
	unsigned int uiKeyIndex,
	unsigned char *pucMastPassword,
	unsigned int uiMastPwdLength,
	unsigned char *pucPassword,
	unsigned int uiPwdLength,
	SM9PairSignEnvelopedKey *pucEnvelopedKey
);
描述：	导入用户的加密密钥对
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiMastKeyIndex[in]		密码设备存储的sm9加密主密钥对的索引值
		uiMastPubKeyIndex[in]	密码设备存储的sm9加密主公钥的索引值
		uiKeyIndex[in]			密码设备存储的sm9密钥对索引值
		pucMastPassword[in]		主公钥密钥导入口令
		uiMastPwdLength[in]		口令长度，不少于8字节
		pucPassword[in]			密钥对导入口令
		uiPwdLength[in]			口令长度，不少于8字节
		pucEnvelopedKey[in]		受保护的用户签名密钥对
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_ImportSignKeyPair_SM9
(
	void *hSessionHandle,
	unsigned int uiMastKeyIndex,
	unsigned int uiMastPubKeyIndex,
	unsigned int uiKeyIndex,
	unsigned char *pucMastPassword,
	unsigned int uiMastPwdLength,
	unsigned char *pucPassword,
	unsigned int uiPwdLength,
	SM9PairSignEnvelopedKey *pucEnvelopedKey
);
/*
原型：	
int SDF_KeyEncapsulePack_SM9
(
	void *hSessionHandle,
	SM9EncMastPublicKey *pucEncMastPubKey,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	unsigned int uiSKeyLen,
	SM9KeyPackage_OLD *pucEncapCipher
	void **phKeyHandle
);
描述：	SM9密钥封装并按结构输出，同时返回密钥句柄。
参数：	hSessionHandle[in]		与设备建立的会话句柄
		pucEncMastPubKey[in]	加密主公钥
		pucUserID[in]			用户ID
		uiUserIDLen[in]			用户ID长度
		uiSKeyLen[in]			被封装的密钥长度
		pucEncapCipher[out]		封装后的密文
		phKeyHandle[out]		会话密钥索引
返回值： 0	成功
        非0	失败，返回错误代码
*/

int SDF_KeyEncapsulePack_SM9
(
	void *hSessionHandle,
	SM9EncMastPublicKey *pucEncMastPubKey,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	unsigned int uiSKeyLen,
	SM9KeyPackage_OLD *pucEncapCipher,
	void **phKeyHandle
);

/*
原型：	
int SDF_KeyEncapsuleUnpack_SM9
(
	void *hSessionHandle,
	unsigned int uiKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	unsigned int uiSKeyLen,
	SM9KeyPackage_OLD *pucEncapCipher,
	unsigned char *pucKey,
	unsigned int *puiKeylen
);
描述：	SM9密钥解封装
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiKeyIndex[in]			用于解封装的sm9加密私钥索引值
		pucUserID[in]			用户ID
		uiUserIDLen[in]			用户ID长度
		uiSKeyLen[in]			被封装的密钥长度
		pucEncapCipher[in]		封装后的密文
		pucKey[out]				返回的密钥数据
		puiKeylen[out]			返回的密钥长度
返回值： 0	成功
        非0	失败，返回错误代码
*/

int SDF_KeyEncapsuleUnpack_SM9
(
	void *hSessionHandle,
	unsigned int uiKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	unsigned int uiSKeyLen,
	SM9KeyPackage_OLD *pucEncapCipher,
	unsigned char *pucKey,
	unsigned int *puiKeylen
);
/*
原型：	
int SDF_ExternalMastKeyGenerateKey_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiSKeyLen,
	unsigned char *pucIV,
	SM9EncMastPublicKey *pucEncMastPubKey,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	SM9Cipher *pucKey,
	void **phKeyHandle
);
描述：	生成会话密钥并用用户ID加密导出
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiAlgID[in]				非对称密钥算法标识
		uiSKeyLen[in]			对称密钥长度		
		pucIV[in]				用于存放输入的IV数据，IV数据长度固定位16个字节，仅当uiAlgID位SGD_SM9_8_CBC、SGD_SM9_8_OFB、SGD_SM9_8_CFB时有效
		pucEncMastPubKey[in]	加密主公钥
		pucUserID[in]			用户ID
		uiUserIDLen[in]			用户ID长度
		pucKey[out]				缓冲区指针，用于存放输出的密钥密文
		phKeyHandle[in]			返回的密钥句柄

返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_ExternalMastKeyGenerateKey_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiSKeyLen,
	unsigned char *pucIV,
	SM9EncMastPublicKey *pucEncMastPubKey,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	SM9Cipher *pucKey,
	void **phKeyHandle
);
/*
原型：	
int SDF_InternalMastKeyGenerateKey_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiSKeyLen,
	unsigned char *pucIV,
	unsigned int uiMastKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	SM9Cipher *pucKey,
	void **phKeyHandle
);
描述：	生成会话密钥并用用户ID加密导出
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiAlgID[in]				非对称密钥算法标识
		uiSKeyLen[in]			对称密钥长度		
		pucIV[in]				用于存放输入的IV数据，IV数据长度固定位16个字节，仅当uiAlgID位SGD_SM9_8_CBC、SGD_SM9_8_OFB、SGD_SM9_8_CFB时有效
		uiMastKeyIndex[in]		密码设备存储的sm9加密主密钥对的索引
		pucUserID[in]			用户ID
		uiUserIDLen[in]			用户ID长度
		pucKey[out]				缓冲区指针，用于存放输出的密钥密文
		phKeyHandle[in]			返回的密钥句柄

返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_InternalMastKeyGenerateKey_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiSKeyLen,
	unsigned char *pucIV,
	unsigned int uiMastKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	SM9Cipher *pucKey,
	void **phKeyHandle
);
/*
原型：	
int SDF_InternalIDGenerateKey_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiSKeyLen,
	unsigned char *pucIV,
	SM9EncMastPublicKey *pucEncMastPubKey,
	unsigned int uiKeyIndex,
	SM9Cipher *pucKey,
	void **phKeyHandle
);
描述：	生成会话密钥并用用户ID加密导出
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiAlgID[in]				非对称密钥算法标识
		uiSKeyLen[in]			对称密钥长度		
		pucIV[in]				用于存放输入的IV数据，IV数据长度固定位16个字节，仅当uiAlgID位SGD_SM9_8_CBC、SGD_SM9_8_OFB、SGD_SM9_8_CFB时有效
		pucEncMastPubKey[in]	加密主公钥
		uiKeyIndex[in]			密码设备存储的SM9加密标识的索引值
		pucKey[out]				缓冲区指针，用于存放输出的密钥密文
		phKeyHandle[in]			返回的密钥句柄

返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_InternalIDGenerateKey_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiSKeyLen,
	unsigned char *pucIV,
	SM9EncMastPublicKey *pucEncMastPubKey,
	unsigned int uiKeyIndex,
	SM9Cipher *pucKey,
	void **phKeyHandle
);
/*
原型：	
int SDF_InternalKeyGenerateKey_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiSKeyLen,
	unsigned char *pucIV,
	unsigned int uiMastKeyIndex,
	unsigned int uiKeyIndex,
	SM9Cipher *pucKey,
	void **phKeyHandle
);
描述：	生成会话密钥并用用户ID加密导出
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiAlgID[in]				非对称密钥算法标识
		uiSKeyLen[in]			对称密钥长度		
		pucIV[in]				用于存放输入的IV数据，IV数据长度固定位16个字节，仅当uiAlgID位SGD_SM9_8_CBC、SGD_SM9_8_OFB、SGD_SM9_8_CFB时有效
		uiMastKeyIndex[in]		密码设备存储的sm9加密主密钥对的索引
		uiKeyIndex[in]			密码设备存储的SM9加密标识的索引值
		pucKey[out]				缓冲区指针，用于存放输出的密钥密文
		phKeyHandle[in]			返回的密钥句柄

返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_InternalKeyGenerateKey_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiSKeyLen,
	unsigned char *pucIV,
	unsigned int uiMastKeyIndex,
	unsigned int uiKeyIndex,
	SM9Cipher *pucKey,
	void **phKeyHandle
);
/*
原型：	
int SDF_ImportKeyWithID_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	SM9Cipher *pucKey,
	void **phKeyHandle
);
描述：	基于标识的SM9导入会话密钥
参数：	hSessionHandle[in]	    与设备建立的会话句柄
		uiKeyIndex[in]	        密码设备内部存储加密私钥的索引值，对应于加密时的公钥
		pucUserID[in]			用户ID
		uiUserIDLen[in]			用户ID长度
		pucKey[in]	            缓冲区指针，用于存放输入的密钥密文
		phKeyHandle[out]	    返回的密钥句柄
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_ImportKeyWithID_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	SM9Cipher *pucKey,
	void **phKeyHandle
);
/*
原型：	
int SDF_ImportKeyWithIndex_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiKeyIndex,
	SM9Cipher *pucKey,
	void **phKeyHandle
);
描述：	基于标识的SM9导入会话密钥
参数：	hSessionHandle[in]	与设备建立的会话句柄
		uiKeyIndex[in]	    密码设备内部存储加密私钥的索引值，对应于加密时的公钥
		pucKey[in]	        缓冲区指针，用于存放输入的密钥密文
		phKeyHandle[out]	返回的密钥句柄
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_ImportKeyWithIndex_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiKeyIndex,
	SM9Cipher *pucKey,
	void **phKeyHandle
);
/*
原型：
int SDF_GenerateUseSignKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	SM9UserSignPrivateKey * pucPrivateKey
);
描述：	生成用户签名密钥对并导出私钥
参数：	hSessionHandle[in]	与设备建立的会话句柄
		uiMastKeyIndex[in]	密码设备存储的sm9签名主密钥对的索引值
		pucUserID[in]		用户ID
		uiUserIDLen[in]	    用户ID长度
		pucPrivateKey[out]	签名私钥
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_GenerateUseSignKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	SM9UserSignPrivateKey * pucPrivateKey
);
/*
原型：
int SDF_GenerateUseEncKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	SM9UserEncPrivateKey * pucPrivateKey
);
描述：	生成用户加密密钥对并导出私钥
参数：	hSessionHandle[in]	与设备建立的会话句柄
		uiMastKeyIndex[in]	密码设备存储的sm9签名主密钥对的索引值
		pucUserID[in]		用户ID
		uiUserIDLen[in]	    用户ID长度
		pucPrivateKey[out]	加密私钥
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_GenerateUseEncKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	SM9UserEncPrivateKey * pucPrivateKey
);
/*
原型：
int SDF_GenerateInternalUseSignKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex,
	unsigned int  uiKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	unsigned int uiStoreFlag
);
描述：	生成用户签名密钥对并存储
参数：	hSessionHandle[in]	与设备建立的会话句柄
		uiMastKeyIndex[in]	密码设备存储的sm9签名主密钥对的索引值
		uiMastKeyIndex[in]	用户签名密钥对的索引值
		pucUserID[in]		用户ID
		uiUserIDLen[in]		用户ID长度(不超过64字节)
		uiStoreFlag[in]		标识存储标志量，0标识不存储标识，1标识存储
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_GenerateInternalUseSignKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex,
	unsigned int  uiKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	unsigned int uiStoreFlag
);
/*
原型：
int SDF_GenerateInternalUseEncKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex,
	unsigned int  uiKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	unsigned int uiStoreFlag
);
描述：	生成用户加密密钥对并存储
参数：	hSessionHandle[in]	与设备建立的会话句柄
		uiMastKeyIndex[in]	密码设备存储的sm9签名主密钥对的索引值
		uiMastKeyIndex[in]	用户加密密钥对的索引值
		pucUserID[in]		用户ID
		uiUserIDLen[in]		用户ID长度
		uiStoreFlag[in]		标识存储标志量，0标识不存储标识，1标识存储
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_GenerateInternalUseEncKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex,
	unsigned int  uiKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	unsigned int uiStoreFlag
);/*
原型：
int SDF_GenerateSignMastKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex
);
描述：	生成签名主密钥对并存储
参数：	hSessionHandle[in]	与设备建立的会话句柄
		uiMastKeyIndex[in]	签名主密钥索引
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_GenerateSignMastKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex
);
/*
原型：
int SDF_GenerateEncMastKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex
);
描述：	生成加密主密钥对并存储
参数：	hSessionHandle[in]	与设备建立的会话句柄
		uiMastKeyIndex[in]	加密主密钥索引
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_GenerateEncMastKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex
);
/*
原型：
int SDF_ExportSignMastPublicKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex,
	SM9SignMastPublicKey *pucSignMastPubKey
);
描述：	导出签名主公钥
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiMastKeyIndex[in]		签名主密钥索引
		pucSignMastPubKey[out]	签名主公钥
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_ExportSignMastPublicKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex,
	SM9SignMastPublicKey *pucSignMastPubKey
);
/*
原型：
int SDF_ExportEncMastPublicKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex,
	SM9EncMastPublicKey *pucEncMastPubKey
);
描述：	导出加密主公钥
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiMastKeyIndex[in]		加密主密钥索引
		pucEncMastPubKey[out]	加密主公钥
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_ExportEncMastPublicKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex,
	SM9EncMastPublicKey *pucEncMastPubKey
);
/*
原型：
int SDF_ExportSignID_SM9
(
	void *hSessionHandle,
	unsigned int  uiKeyIndex,
	unsigned char *pucUserID,
	unsigned int *puiUserIDlen
);
描述：	导出签名标识
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiKeyIndex[in]			用户签名密钥索引
		pucUserID[out]			用户ID
		pucUserID[out]			用户ID长度
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_ExportSignID_SM9
(
	void *hSessionHandle,
	unsigned int  uiKeyIndex,
	unsigned char *pucUserID,
	unsigned int *puiUserIDlen
);
/*
原型：
int SDF_ExportEncID_SM9
(
	void *hSessionHandle,
	unsigned int  uiKeyIndex,
	unsigned char *pucUserID,
	unsigned int *puiUserIDlen
);
描述：	导出加密标识
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiKeyIndex[in]			用户加密密钥索引
		pucUserID[out]			用户ID
		pucUserID[out]			用户ID长度
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_ExportEncID_SM9
(
	void *hSessionHandle,
	unsigned int  uiKeyIndex,
	unsigned char *pucUserID,
	unsigned int *puiUserIDlen
);

/*
原型：仅供测试使用
int SDF_ImportSignMastPrivateKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex,
	SM9SignMastPrivateKey *pucSignMastPriKey
);
描述：	导入签名主私钥
参数：	hSessionHandle[in]			与设备建立的会话句柄
		uiMastKeyIndex[in]			签名主密钥索引
		pucSignMastPriKey[in]		签名主私钥
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_ImportSignMastPrivateKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex,
	SM9SignMastPrivateKey *pucSignMastPriKey
);
/*
原型：仅供测试使用
int SDF_ImportEncMastPrivateKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex,
	SM9EncMastPrivateKey *pucEncMastPriKey
);
描述：	导入加密主私钥
参数：	hSessionHandle[in]			与设备建立的会话句柄
		uiMastKeyIndex[in]			加密主密钥索引
		pucEncMastPriKey[in]		加密主私钥
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_ImportEncMastPrivateKey_SM9
(
	void *hSessionHandle,
	unsigned int  uiMastKeyIndex,
	SM9EncMastPrivateKey *pucEncMastPriKey
);
/*
原型：
int SDF_BackupAsymKey
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiType,
	unsigned int uiKeyIndex,
	SM9EncMastPublicKey *pucEncMastPubKey,
	unsigned char *pucIV,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	unsigned char *pucPubKey,
	unsigned int *puiPubKeyLen,
	SM9Cipher *pucEncPriKey
);
描述：	密钥备份（公钥明文导出，私钥使用外送标识加密导出）
参数：	hSessionHandle[in]			与设备建立的会话句柄
		uiAlgID[in]					SM9算法机制
		uiType[in]					密钥类型1表示签名 2表示加密
		uiKeyIndex[in]				密钥索引
		pucEncMastPubKey [in]		加密主公钥分量
		pucIV [in]					用于存放输入的IV数据
		pucUserID[in]				用户标识
		uiUserIDLen[in]			    用户标识长度
		pucPubKey[out]				公钥
		puiPubKeyLen[out]			公钥长度
		pucEncPriKey[out]			加密的私钥
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_BackupAsymKey
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiType,
	unsigned int uiKeyIndex,
	SM9EncMastPublicKey *pucEncMastPubKey,
	unsigned char *pucIV,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	unsigned char *pucPubKey,
	unsigned int *puiPubKeyLen,
	SM9Cipher *pucEncPriKey
);
/******************************非对称密码运算函数************************************/

/*
原型：	
int SDF_ExternalPublicKeyOperation_RSA
(
    void *hSessionHandle,
    RSArefPublicKey *pucPublicKey,
    unsigned char *pucDataInput,
    unsigned int  uiInputLength,
    unsigned char *pucDataOutput,
    unsigned int  *puiOutputLength
);
描述：	指定使用外部公钥对数据进行运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    pucPublicKey[in]	外部RSA公钥结构
	    pucDataInput[in]	缓冲区指针，用于存放输入的数据
	    uiInputLength[in]	输入的数据长度
	    pucDataOutput[out]	缓冲区指针，用于存放输出的数据
	    puiOutputLength[out]输出的数据长度
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	数据格式由应用层封装
*/
int SDF_ExternalPublicKeyOperation_RSA
(
	void *hSessionHandle,
	RSArefPublicKey *pucPublicKey,
	unsigned char *pucDataInput,
	unsigned int  uiInputLength,
	unsigned char *pucDataOutput,
	unsigned int  *puiOutputLength
);

/*
原型：	
int SDF_ExternalPrivateKeyOperation_RSA
(
    void *hSessionHandle,
    RSArefPrivateKey *pucPrivateKey,
    unsigned char *pucDataInput,
    unsigned int  uiInputLength,
    unsigned char *pucDataOutput,
    unsigned int  *puiOutputLength
);
描述：	指定使用外部私钥对数据进行运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    pucPrivateKey[in]	外部RSA私钥结构
	    pucDataInput[in]	缓冲区指针，用于存放输入的数据
	    uiInputLength[in]	输入的数据长度
	    pucDataOutput[out]	缓冲区指针，用于存放输出的数据
	    puiOutputLength[out]输出的数据长度
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	数据格式由应用层封装
*/
int SDF_ExternalPrivateKeyOperation_RSA
(
	void *hSessionHandle,
	RSArefPrivateKey *pucPrivateKey,
	unsigned char *pucDataInput,
	unsigned int  uiInputLength,
	unsigned char *pucDataOutput,
	unsigned int  *puiOutputLength
);

/*
原型：	
int SDF_InternalPublicKeyOperation_RSA(
    void *hSessionHandle,
    unsigned int  uiKeyIndex,
    unsigned char *pucDataInput,
    unsigned int  uiInputLength,
    unsigned char *pucDataOutput,
    unsigned int  *puiOutputLength
);
描述：	使用内部指定索引的公钥对数据进行运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiKeyIndex[in]	    密码设备内部存储公钥的索引值
	    pucDataInput[in]	缓冲区指针，用于存放外部输入的数据
	    uiInputLength[in]	输入的数据长度
	    pucDataOutput[out]	缓冲区指针，用于存放输出的数据
	    puiOutputLength[out]输出的数据长度
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	索引范围仅限于内部签名密钥对，数据格式由应用层封装
*/
int SDF_InternalPublicKeyOperation_RSA
(
	void *hSessionHandle,
	unsigned int  uiKeyIndex,
	unsigned char *pucDataInput,
	unsigned int  uiInputLength,
	unsigned char *pucDataOutput,
	unsigned int  *puiOutputLength
);

/*
原型：	
int SDF_InternalPrivateKeyOperation_RSA
(
    void *hSessionHandle,
    unsigned int  uiKeyIndex,
    unsigned char *pucDataInput,
    unsigned int  uiInputLength,
    unsigned char *pucDataOutput,
    unsigned int  *puiOutputLength
);
描述：	使用内部指定索引的私钥对数据进行运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiKeyIndex[in]	    密码设备内部存储私钥的索引值
	    pucDataInput[in]	缓冲区指针，用于存放外部输入的数据
	    uiInputLength[in]	输入的数据长度
	    pucDataOutput[out]	缓冲区指针，用于存放输出的数据
	    puiOutputLength[out]输出的数据长度
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	索引范围仅限于内部签名密钥对，数据格式由应用层封装
*/
int SDF_InternalPrivateKeyOperation_RSA
(
	void *hSessionHandle,
	unsigned int  uiKeyIndex,
	unsigned char *pucDataInput,
	unsigned int  uiInputLength,
	unsigned char *pucDataOutput,
	unsigned int  *puiOutputLength
);

/*
原型：	
int SDF_InternalPublicKeyOperation_RSA
(
    void *hSessionHandle,
    unsigned int  uiKeyIndex,
    unsigned char *pucDataInput,
    unsigned int  uiInputLength,
    unsigned char *pucDataOutput,
    unsigned int  *puiOutputLength
);
描述：	使用内部指定索引的公钥对数据进行运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiKeyIndex[in]	    密码设备内部存储公钥的索引值
	    pucDataInput[in]	缓冲区指针，用于存放外部输入的数据
	    uiInputLength[in]	输入的数据长度
	    pucDataOutput[out]	缓冲区指针，用于存放输出的数据
	    puiOutputLength[out]输出的数据长度
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	索引范围仅限于内部签名密钥对，数据格式由应用层封装
*/
int SDF_InternalPublicKeyOperation_RSA_Ex
(
	void *hSessionHandle,
	unsigned int  uiKeyIndex,
	unsigned int  uiKeyUsage,
	unsigned char *pucDataInput,
	unsigned int  uiInputLength,
	unsigned char *pucDataOutput,
	unsigned int  *puiOutputLength
);

/*
原型：	
int SDF_InternalPrivateKeyOperation_RSA(
    void *hSessionHandle,
    unsigned int  uiKeyIndex,
    unsigned char *pucDataInput,
    unsigned int  uiInputLength,
    unsigned char *pucDataOutput,
    unsigned int  *puiOutputLength
);
描述：	使用内部指定索引的私钥对数据进行运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiKeyIndex[in]	    密码设备内部存储私钥的索引值
	    pucDataInput[in]	缓冲区指针，用于存放外部输入的数据
	    uiInputLength[in]	输入的数据长度
	    pucDataOutput[out]	缓冲区指针，用于存放输出的数据
	    puiOutputLength[out]输出的数据长度
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	索引范围仅限于内部签名密钥对，数据格式由应用层封装
*/
int SDF_InternalPrivateKeyOperation_RSA_Ex
(
	void *hSessionHandle,
	unsigned int  uiKeyIndex,
	unsigned int uiKeyUsage,
	unsigned char *pucDataInput,
	unsigned int  uiInputLength,
	unsigned char *pucDataOutput,
	unsigned int  *puiOutputLength
);

/*
原型：	
int SDF_ExternalSign_ECC
(
    void *hSessionHandle,
    unsigned int uiAlgID,
    ECCrefPrivateKey *pucPrivateKey,
    unsigned char *pucData,
    unsigned int  uiDataLength,
    ECCSignature *pucSignature
);
描述：	使用外部ECC私钥对数据进行签名运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiAlgID[in]	        算法标识，指定使用的ECC算法
	    pucPrivateKey[in]	外部ECC私钥结构
	    pucData[in]	        缓冲区指针，用于存放外部输入的数据
	    uiDataLength[in]	输入的数据长度
	    pucSignature[out]	缓冲区指针，用于存放输出的签名值数据
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_ExternalSign_ECC
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	ECCrefPrivateKey *pucPrivateKey,
	unsigned char *pucData,
	unsigned int  uiDataLength,
	ECCSignature *pucSignature
);

/*
原型：	
int SDF_ExternalVerify_ECC(
    void *hSessionHandle,
    unsigned int uiAlgID,
    ECCrefPublicKey *pucPublicKey,
    unsigned char *pucDataInput,
    unsigned int  uiInputLength,
    ECCSignature *pucSignature
);
描述：	使用外部ECC公钥对ECC签名值进行验证运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiAlgID[in]	        算法标识，指定使用的ECC算法
	    pucPublicKey[in]	外部ECC公钥结构
	    pucData[in]	        缓冲区指针，用于存放外部输入的数据
	    uiDataLength[in]	输入的数据长度
	    pucSignature[in]	缓冲区指针，用于存放输入的签名值数据
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	对原文的杂凑运算，在函数外部完成。
*/
int SDF_ExternalVerify_ECC
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	ECCrefPublicKey *pucPublicKey,
	unsigned char *pucDataInput,
	unsigned int  uiInputLength,
	ECCSignature *pucSignature
);


/*
原型：	
int SDF_InternalSign_ECC
(
    void *hSessionHandle,
    unsigned int  uiISKIndex,
    unsigned char *pucData,
    unsigned int  uiDataLength,
    ECCSignature *pucSignature
);
描述：	使用内部ECC私钥对数据进行签名运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiISKIndex[in]	    密码设备内部存储的ECC签名私钥的索引值
	    pucData[in]	        缓冲区指针，用于存放外部输入的数据
	    uiDataLength[in]	输入的数据长度
	    pucSignature[out]	缓冲区指针，用于存放输出的签名值数据
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	对原文的杂凑运算，在函数外部完成。
*/
int SDF_InternalSign_ECC
(
	void *hSessionHandle,
	unsigned int  uiISKIndex,
	unsigned char *pucData,
	unsigned int  uiDataLength,
	ECCSignature *pucSignature
);

/*
原型：	
int SDF_InternalVerify_ECC
(
    void *hSessionHandle,
    unsigned int  uiISKIndex,
    unsigned char *pucData,
    unsigned int  uiDataLength,
    ECCSignature *pucSignature
);
描述：	使用内部ECC公钥对ECC签名值进行验证运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiISKIndex[in]	    密码设备内部存储的ECC签名公钥的索引值
	    pucData[in]	        缓冲区指针，用于存放外部输入的数据
	    uiDataLength[in]	输入的数据长度
	    pucSignature[in]	缓冲区指针，用于存放输入的签名值数据
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	对原文的杂凑运算，在函数外部完成。
*/
int SDF_InternalVerify_ECC
(
	void *hSessionHandle,
	unsigned int  uiISKIndex,
	unsigned char *pucData,
	unsigned int  uiDataLength,
	ECCSignature *pucSignature
);

/*
原型：	
int SDF_ExternalEncrytp_ECC
(
    void *hSessionHandle,
    unsigned int uiAlgID,
    ECCrefPublicKey *pucPublicKey,
    unsigned char *pucData,
    unsigned int  uiDataLength,
    ECCCipher *pucEncData
);
描述：	使用外部ECC公钥对数据进行加密运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiAlgID[in]	        算法标识，指定使用的ECC算法
	    pucPublicKey[in]	外部ECC公钥结构
	    pucData[in]	        缓冲区指针，用于存放外部输入的数据
	    uiDataLength[in]	输入的数据长度
	    pucEncData[out]	    缓冲区指针，用于存放输出的数据密文
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	输入的数据长度uiDataLength不大于ECCref_MAX_LEN。
*/
int SDF_ExternalEncrypt_ECC
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	ECCrefPublicKey *pucPublicKey,
	unsigned char *pucData,
	unsigned int  uiDataLength,
	ECCCipher *pucEncData
);

/*
原型：	
int SDF_ExternalDecrypt_ECC
(
    void *hSessionHandle,
    unsigned int uiAlgID,
    ECCrefPrivateKey *pucPrivateKey,
    ECCCipher *pucEncData,
    unsigned char *pucData,
    unsigned int  *puiDataLength
);
描述：	使用外部ECC私钥进行解密运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiAlgID[in]	        算法标识，指定使用的ECC算法
	    pucPrivateKey[in]	外部ECC私钥结构
	    pucEncData[in]	    缓冲区指针，用于存放输入的数据密文
	    pucData[out]	    缓冲区指针，用于存放输出的数据明文
	    puiDataLength[out]	输出的数据明文长度
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_ExternalDecrypt_ECC
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	ECCrefPrivateKey *pucPrivateKey,
	ECCCipher *pucEncData,
	unsigned char *pucData,
	unsigned int  *puiDataLength
);


//added by andy 2019.01.10 for sm9
/*
原型：	
int SDF_InternalIDSign_SM9
(
	void *hSessionHandle,
	SM9SignMastPublicKey *pucSignMastPubKey,
	unsigned int uiKeyIndex,
	unsigned char *pucData,
	unsigned int  uiDataLength,
	SM9Signature *pucSignature
);
描述：	使用外送签名主公钥和内部SM9私钥对数据进行签名运算
参数：	hSessionHandle[in]		与设备建立的会话句柄
		pucSignMastPubKey[in]	签名主公钥
		uiKeyIndex[in]			密码设备内部存储的SM9签名私钥的索引值
		pucData[in]				缓冲区指针，用于存放外部输入的数据
		uiDataLength[in]		输入的数据长度
		pucSignature[out]	    缓冲区指针，用于存放输出的签名值数据
返回值： 0	成功
		非0	失败，返回错误代码
备注：输入数据为消息原文的杂凑值
*/
int SDF_InternalIDSign_SM9
(
	void *hSessionHandle,
	SM9SignMastPublicKey *pucSignMastPubKey,
	unsigned int uiKeyIndex,
	unsigned char *pucData,
	unsigned int  uiDataLength,
	SM9Signature *pucSignature
);
/*
原型：	
int SDF_InternalKeySign_SM9
(
	void *hSessionHandle,
	unsigned int uiMastKeyIndex,
	unsigned int uiKeyIndex,
	unsigned char *pucData,
	unsigned int  uiDataLength,
	SM9Signature *pucSignature
);
描述：	使用外送签名主公钥和内部SM9私钥对数据进行签名运算
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiMastKeyIndex[in]		密码设备内部存储签名主公钥的索引值
		uiKeyIndex[in]			密码设备内部存储的SM9签名私钥的索引值
		pucData[in]				缓冲区指针，用于存放外部输入的数据
		uiDataLength[in]		输入的数据长度
		pucSignature[out]	    缓冲区指针，用于存放输出的签名值数据
返回值： 0	成功
		非0	失败，返回错误代码
备注：输入数据为消息原文的杂凑值
*/
int SDF_InternalKeySign_SM9
(
	void *hSessionHandle,
	unsigned int uiMastKeyIndex,
	unsigned int uiKeyIndex,
	unsigned char *pucData,
	unsigned int  uiDataLength,
	SM9Signature *pucSignature
);
/*
原型：	
int SDF_ExternalMastKeyEncrypt_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	SM9EncMastPublicKey *pucEncMastPubKey,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	unsigned char *pucIV,
	unsigned char *pucData,
	unsigned int uiDataLength,
	SM9Cipher *pucEncData
);
描述：	使用外部传入的用户ID和加密主公钥对输入数据做加密运算并输出结果
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiAlgID[in]				非对称密钥算法标识	
		pucEncMastPubKey[in]	SM9加密主公钥
		pucUserID[in]			用户ID
		uiUserIDLen[in]			用户ID长度
		pucIV[in]				用于存放输入的IV数据，IV数据长度固定位16个字节，仅当uiAlgID位SGD_SM9_8_CBC、SGD_SM9_8_OFB、SGD_SM9_8_CFB时有效
		pucData[in]				缓冲区指针，用于存放外部输入的数据
		uiDataLength[in]		输入数据长度
		pucEncData[out]			缓冲区指针，用于存放输出的密钥密文

返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_ExternalMastKeyEncrypt_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	SM9EncMastPublicKey *pucEncMastPubKey,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	unsigned char *pucIV,
	unsigned char *pucData,
	unsigned int uiDataLength,
	SM9Cipher *pucEncData
);
/*
原型：	
int SDF_InternalMastKeyEncrypt_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiMastKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	unsigned char *pucIV,
	unsigned char *pucData,
	unsigned int uiDataLength,
	SM9Cipher *pucEncData
);
描述：	使用外部传入的用户ID和加密主公钥索引对输入数据做加密运算并输出结果
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiAlgID[in]				非对称密钥算法标识	
		uiMastKeyIndex[in]		密码设备内部存储加密主公钥的索引值
		pucUserID[in]			用户ID
		uiUserIDLen[in]			用户ID长度
		pucIV[in]				用于存放输入的IV数据，IV数据长度固定位16个字节，仅当uiAlgID位SGD_SM9_8_CBC、SGD_SM9_8_OFB、SGD_SM9_8_CFB时有效
		pucData[in]				缓冲区指针，用于存放外部输入的数据
		uiDataLength[in]		输入数据长度
		pucEncData[out]			缓冲区指针，用于存放输出的密钥密文

返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_InternalMastKeyEncrypt_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiMastKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	unsigned char *pucIV,
	unsigned char *pucData,
	unsigned int uiDataLength,
	SM9Cipher *pucEncData
);
/*
原型：	
int SDF_InternalIDEncrypt_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	SM9EncMastPublicKey *pucEncMastPubKey,
	unsigned int uiKeyIndex,
	unsigned char *pucIV,
	unsigned char *pucData,
	unsigned int uiDataLength,
	SM9Cipher *pucEncData
);
描述：	使用内部用户ID和外部加密主公钥对输入数据做加密运算并输出结果
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiAlgID[in]				非对称密钥算法标识	
		pucEncMastPubKey[in]	SM9加密主公钥
		uiKeyIndex[in]			密码设备内部存储标识的索引值
		pucIV[in]				用于存放输入的IV数据，IV数据长度固定位16个字节，仅当uiAlgID位SGD_SM9_8_CBC、SGD_SM9_8_OFB、SGD_SM9_8_CFB时有效
		pucData[in]				缓冲区指针，用于存放外部输入的数据
		uiDataLength[in]		输入数据长度
		pucEncData[out]			缓冲区指针，用于存放输出的密钥密文

返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_InternalIDEncrypt_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	SM9EncMastPublicKey *pucEncMastPubKey,
	unsigned int uiKeyIndex,
	unsigned char *pucIV,
	unsigned char *pucData,
	unsigned int uiDataLength,
	SM9Cipher *pucEncData
);
/*
原型：	
int SDF_InternalKeyEncrypt_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiMastKeyIndex,
	unsigned int uiKeyIndex,
	unsigned char *pucIV,
	unsigned char *pucData,
	unsigned int uiDataLength,
	SM9Cipher *pucEncData
);
描述：	使用内部的用户ID和加密主公钥索引对输入数据做加密运算并输出结果
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiAlgID[in]				非对称密钥算法标识	
		uiMastKeyIndex[in]		密码设备内部存储加密主公钥的索引值
		uiKeyIndex[in]			密码设备内部存储标识的索引值
		pucIV[in]				用于存放输入的IV数据，IV数据长度固定位16个字节，仅当uiAlgID位SGD_SM9_8_CBC、SGD_SM9_8_OFB、SGD_SM9_8_CFB时有效
		pucData[in]				缓冲区指针，用于存放外部输入的数据
		uiDataLength[in]		输入数据长度
		pucEncData[out]			缓冲区指针，用于存放输出的密钥密文

返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_InternalKeyEncrypt_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiMastKeyIndex,
	unsigned int uiKeyIndex,
	unsigned char *pucIV,
	unsigned char *pucData,
	unsigned int uiDataLength,
	SM9Cipher *pucEncData
);
/*
原型：	
int SDF_DecryptWithID_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	SM9Cipher *pucEncData,
	unsigned char *pucData,
	unsigned int *puiDataLength
	
);
描述：	使用外部传入的用户ID和私钥索引号对输入密文进行解密
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiAlgID[in]				非对称密钥算法标识	
		uiKeyIndex[in]			私钥索引
		pucUserID[in]			用户ID
		uiUserIDLen[in]			用户ID长度
		pucEncData[in]			密文
		pucData[out]			缓冲区指针，用于存放输出的明文数据
		puiDataLength[out]		输出数据长度
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_DecryptWithID_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	SM9Cipher *pucEncData,
	unsigned char *pucData,
	unsigned int *puiDataLength
	
);
/*
原型：	
int SDF_DecryptWithIndex_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiKeyIndex,
	SM9Cipher *pucEncData,
	unsigned char *pucData,
	unsigned int *puiDataLength
	
);
描述：	使用内部的用户ID和私钥索引号对输入密文进行解密
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiAlgID[in]				非对称密钥算法标识	
		uiKeyIndex[in]			私钥索引
		pucEncData[in]			密文
		pucData[out]			缓冲区指针，用于存放输出的明文数据
		puiDataLength[out]		输出数据长度
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_DecryptWithIndex_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int uiKeyIndex,
	SM9Cipher *pucEncData,
	unsigned char *pucData,
	unsigned int *puiDataLength
	
);
/*
原型：	
int SDF_ExternalMastKeyVerify_SM9
(
	void *hSessionHandle,
	SM9SignMastPublicKey *pucSignMastPubKey,
	unsigned char * pucUserID,
	unsigned int uiUserIDLen,
	unsigned char *pucData,
	unsigned int  uiDataLength,
	SM9Signature *pucSignature
);
描述：	使用外送签名主公钥和用户ID做签名验证
参数：	hSessionHandle[in]		与设备建立的会话句柄
		pucSignMastPubKey[in]	签名主公钥
		pucUserID[in]			验签者ID
		uiUserIDLen[in]			验签者ID长度
		pucData[in]				明文数据
		uiDataLength[in]		数据长度
		pucSignature[in]		待验证签名
返回值： 0	成功
		非0	失败，返回错误代码
备注：输入数据为消息原文的杂凑值
*/
int SDF_ExternalMastKeyVerify_SM9
(
	void *hSessionHandle,
	SM9SignMastPublicKey *pucSignMastPubKey,
	unsigned char * pucUserID,
	unsigned int uiUserIDLen,
	unsigned char *pucData,
	unsigned int  uiDataLength,
	SM9Signature *pucSignature
);
/*
原型：	
int SDF_InternalMastKeyVerify_SM9
(
	void *hSessionHandle,
	unsigned int uiMastKeyIndex,
	unsigned char * pucUserID,
	unsigned int uiUserIDLen,
	unsigned char *pucData,
	unsigned int  uiDataLength,
	SM9Signature *pucSignature
);
描述：	使用外送用户ID和签名主公钥索引做签名验证
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiMastKeyIndex[in]		密码设备内部存储签名主公钥的索引值
		pucUserID[in]			验签者ID
		uiUserIDLen[in]			验签者ID长度
		pucData[in]				明文数据
		uiDataLength[in]		数据长度
		pucSignature[in]		待验证签名
返回值： 0	成功
		非0	失败，返回错误代码
备注：输入数据为消息原文的杂凑值
*/
int SDF_InternalMastKeyVerify_SM9
(
	void *hSessionHandle,
	unsigned int uiMastKeyIndex,
	unsigned char * pucUserID,
	unsigned int uiUserIDLen,
	unsigned char *pucData,
	unsigned int  uiDataLength,
	SM9Signature *pucSignature
);
/*
原型：	
int SDF_InternalIDVerify_SM9
(
	void *hSessionHandle,
	SM9SignMastPublicKey *pucSignMastPubKey,
	unsigned int uiKeyIndex,
	unsigned char *pucData,
	unsigned int  uiDataLength,
	SM9Signature *pucSignature
);
描述：	使用外送签名主公钥和内部用户ID做签名验证
参数：	hSessionHandle[in]		与设备建立的会话句柄
		pucSignMastPubKey[in]	签名主公钥
		uiKeyIndex[in]			密码设备内部存储签名密钥的索引值
		pucData[in]				明文数据
		uiDataLength[in]		数据长度
		pucSignature[in]		待验证签名
返回值： 0	成功
		非0	失败，返回错误代码
备注：输入数据为消息原文的杂凑值
*/
int SDF_InternalIDVerify_SM9
(
	void *hSessionHandle,
	SM9SignMastPublicKey *pucSignMastPubKey,
	unsigned int uiKeyIndex,
	unsigned char *pucData,
	unsigned int  uiDataLength,
	SM9Signature *pucSignature
);
/*
原型：	
int SDF_InternalKeyVerify_SM9
(
	void *hSessionHandle,
	unsigned int uiMastKeyIndex,
	unsigned int uiKeyIndex,
	unsigned char *pucData,
	unsigned int  uiDataLength,
	SM9Signature *pucSignature
);
描述：	使用外送用户ID和签名主公钥索引做签名验证
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiMastKeyIndex[in]		密码设备内部存储签名主公钥的索引值
		uiKeyIndex[in]			密码设备内部存储签名密钥的索引值
		pucData[in]				明文数据
		uiDataLength[in]		数据长度
		pucSignature[in]		待验证签名
返回值： 0	成功
		非0	失败，返回错误代码
备注：输入数据为消息原文的杂凑值
*/
int SDF_InternalKeyVerify_SM9
(
	void *hSessionHandle,
	unsigned int uiMastKeyIndex,
	unsigned int uiKeyIndex,
	unsigned char *pucData,
	unsigned int  uiDataLength,
	SM9Signature *pucSignature
);
/*
原型：	int SDF_GenerateAgreementDataWithPAIR_SM9
(
	void *hSessionHandle,
	unsigned int uiISKIndex,
	unsigned int uiKeyBits,
	unsigned char *pucResponseID,
	unsigned int uiResponseIDLen,
	SM9EncMastPublicKey  *pucEncMastPubKey,
	SM9EncMastPublicKey  *pucSponsorTempPublicKey,
	void **phAgreementHandle
);
描述：	使用SM9 PAIR密钥协商算法，为计算会话密钥而产生协商参数，同时返回临时SM9 PAIR密钥对的公钥及协商句柄。密钥协商第一步，密钥协商的发起方首先调用本函数。
		如果在具体的应用中，协商双方没有统一分配的ID，可以将ID设定为常量。需要操作员权限。
参数：	hSessionHandle[in]				与设备建立的会话句柄
        uiISKIndex[in]					指定的SM9用户密钥索引	???第一步按SM9国密标准规范 第三步用
        uiKeyBits[in]					要求协商的会话密钥长度	???第一步按SM9国密标准规范 第三步用
        pucResponseID[in]				响应方ID值
        uiResponseIDLen[in]				响应方ID长度
        pucEncMastPubKey[in]			发起方SM9主公钥结构
        pucSponsorTempPublicKey[out]	返回的发起方临时SM9主公钥结构
        phAgreementHandle[out]			返回的协商句柄，用于计算协商密钥
返回值： 0	成功
		非0	失败，返回错误代码
备注：	本函数由发起方调用。生成密钥协商参数并输出。
如果在具体的应用中，协商双方没有统一分配的ID，可以将ID设定为常量。
*/
int SDF_GenerateAgreementDataWithPAIR_SM9
(
	void *hSessionHandle,
	unsigned int uiISKIndex,
	unsigned int uiKeyBits,
	unsigned char *pucResponseID,
	unsigned int uiResponseIDLen,
	SM9EncMastPublicKey  *pucEncMastPubKey,
	SM9EncMastPublicKey  *pucSponsorTempPublicKey,
	void **phAgreementHandle
);

/*
原型：
int SDF_GenerateAgreementDataAndKey_SM9
(
	void *hSessionHandle,
	unsigned int uiISKIndex,
	unsigned int uiKeyBits,
	unsigned char *pucResponseID,
	unsigned int uiResponseIDLen,
	unsigned char *pucSponsorID,
	unsigned int uiSponsorIDLen,
	SM9EncMastPublicKey *pucSponsorPublicKey,
	SM9EncMastPublicKey *pucSponsorTempPublicKey,
	SM9EncMastPublicKey  *pucResponseTempPublicKey,
	SM9HashVal			 *pucResponseHashVal,
	void **phKeyHandle
);
描述：	使用PAIR密钥协商算法，产生协商参数并计算会话密钥，输出临时PAIR密钥对公钥，并返回产生的密钥句柄。密钥协商第二步，密钥协商的响应方调用本函数。
        如果在具体的应用中，协商双方没有统一分配的ID，可以将ID设定为常量。需要操作员权限。
参数：	hSessionHandle[in]			与设备建立的会话句柄
		uiISKIndex[in]				SM9密钥索引
		uiKeyBits[in]				协商后要求输出的密钥长度
		pucResponseID[in]			响应方ID值
		uiResponseIDLength[in]		响应方ID长度
		pucSponsorID[in]			发起方ID值
		uiSponsorIDLength[in]		发起方ID长度
		pucSponsorPublicKey[in]		发起方加密主公钥
		pucSponsorTmpPublicKey[in]	发起方临时主公钥
		pucResponseTmpPublicKey[out]响应方临时主公钥
		pucResponseHashVal[out]		响应方确认值
		phKeyHandle[out]			返回的密钥句柄
返回值： 0	成功
		非0	失败，返回错误代码
备注：	本函数由响应方调用。
如果在具体的应用中，协商双方没有统一分配的ID，可以将ID设定为常量
*/
int SDF_GenerateAgreementDataAndKey_SM9
(
	void *hSessionHandle,
	unsigned int uiISKIndex,
	unsigned int uiKeyBits,
	unsigned char *pucResponseID,
	unsigned int uiResponseIDLen,
	unsigned char *pucSponsorID,
	unsigned int uiSponsorIDLen,
	SM9EncMastPublicKey *pucSponsorPublicKey,
	SM9EncMastPublicKey *pucSponsorTempPublicKey,
	SM9EncMastPublicKey  *pucResponseTempPublicKey,
	SM9HashVal			 *pucResponseHashVal,
	void **phKeyHandle
);
/*
原型：	
int SDF_GenerateKey_SM9
(
	void *hSessionHandle,
	unsigned char *pucSponsorID,
	unsigned int uiSponsorIDLen,
	SM9EncMastPublicKey *pucEncMastPubKey,
	SM9EncMastPublicKey *pucResponseTempPublicKey,
	void *hAgreementHandle,
	SM9HashVal          *pucResponseHashVal,
	SM9HashVal          *pucSponsorHashVal,
	void **phKeyHandle
);
描述：	使用SM9 PAIR密钥协商算法，使用自身协商句柄和响应方的协商参数计算会话密钥，同时返回会话密钥句柄。
参数：	hSessionHandle[in]				与设备建立的会话句柄
		pucSponsorID[in]				发起方ID值
		uiSponsorIDLen[in]				发起方ID长度
		pucEncMastPubKey[in]			加密主公钥
		pucResponseTempPublicKey[in]	响应方临时主公钥
		hAgreementHandle[in]			协商句柄，用于计算协商密钥
		pucResponseHashVal[in]	        响应方确认值
		pucSponsorHashVal[out]	        发起方确认值
		phKeyHandle[out]				返回的密钥句柄
返回值： 0	成功
		非0	失败，返回错误代码
备注：	协商的发起方获得响应方的协商参数后调用本函数，计算会话密钥。
如果在具体的应用中，协商双方没有统一分配的ID，可以将ID设定为常量。
*/
int SDF_GenerateKey_SM9
(
	void *hSessionHandle,
	unsigned char *pucSponsorID,
	unsigned int uiSponsorIDLen,
	SM9EncMastPublicKey *pucEncMastPubKey,
	SM9EncMastPublicKey *pucResponseTempPublicKey,
	void *hAgreementHandle,
	SM9HashVal          *pucResponseHashVal,
	SM9HashVal          *pucSponsorHashVal,
	void **phKeyHandle
);
/*
原型：	
int SDF_AgreeKey_SM9 
(
    void *hSessionHandle, 
    SM9HashVal *pucSponsorHashVal,
    void *phKeyHandle
);
描述：	使用外部ECC私钥进行解密运算
参数：	hSessionHandle[in]	    与设备建立的会话句柄
	    hAgreementHandle[in]	协商句柄
	    pucSponsorHashVal[in]	发起方确认值
	    phKeyHandle[in]	        返回的密钥句柄
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_AgreeKey_SM9 
(
	void *hSessionHandle, 
	SM9HashVal *pucSponsorHashVal,
	void *phKeyHandle
);
/***************************对称密码运算函数**************************************/
/*
原型：	
int SDF_Encrypt
(
    void *hSessionHandle,
    void *hKeyHandle,
    unsigned int uiAlgID,
    unsigned char *pucIV,
    unsigned char *pucData,
    unsigned int uiDataLength,
    unsigned char *pucEncData,
    unsigned int  *puiEncDataLength
);
描述：	使用指定的密钥句柄和IV对数据进行对称加密运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    hKeyHandle[in]	    指定的密钥句柄
	    uiAlgID[in]	        算法标识，指定对称加密算法
	    pucIV[in|out]	    缓冲区指针，用于存放输入和返回的IV数据
	    pucData[in]	        缓冲区指针，用于存放输入的数据明文
	    uiDataLength[in]	输入的数据明文长度
	    pucEncData[out]	    缓冲区指针，用于存放输出的数据密文
	    puiEncDataLength[out]输出的数据密文长度
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	此函数不对数据进行填充处理，输入的数据必须是指定算法分组长度的整数倍。
*/
int SDF_Encrypt
(
	void *hSessionHandle,
	void *hKeyHandle,
	unsigned int uiAlgID,
	unsigned char *pucIV,
	unsigned char *pucData,
	unsigned int uiDataLength,
	unsigned char *pucEncData,
	unsigned int  *puiEncDataLength
);

/*
原型：	
int SDF_Decrypt 
(
    void *hSessionHandle,
    void *hKeyHandle,
    unsigned int uiAlgID,
    unsigned char *pucIV,
    unsigned char *pucEncData,
    unsigned int  uiEncDataLength,
    unsigned char *pucData,
    unsigned int *puiDataLength
);
描述：	使用指定的密钥句柄和IV对数据进行对称解密运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    hKeyHandle[in]	    指定的密钥句柄
	    uiAlgID[in]	        算法标识，指定对称加密算法
	    pucIV[in|out]	    缓冲区指针，用于存放输入和返回的IV数据
	    pucEncData[in]	    缓冲区指针，用于存放输入的数据密文
	    uiEncDataLength[in]	输入的数据密文长度
	    pucData[out]	    缓冲区指针，用于存放输出的数据明文
	    puiDataLength[out]	输出的数据明文长度
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	此函数不对数据进行填充处理，输入的数据必须是指定算法分组长度的整数倍。
*/
int SDF_Decrypt
(
	void *hSessionHandle,
	void *hKeyHandle,
	unsigned int uiAlgID,
	unsigned char *pucIV,
	unsigned char *pucEncData,
	unsigned int  uiEncDataLength,
	unsigned char *pucData,
	unsigned int *puiDataLength
);

/*
原型：	
int SDF_CalculateMAC
(
    void *hSessionHandle,
    void *hKeyHandle,
    unsigned int uiAlgID,
    unsigned char *pucIV,
    unsigned char *pucData,
    unsigned int uiDataLength,
    unsigned char *pucMAC,
    unsigned int  *puiMACLength
);
描述：	使用指定的密钥句柄和IV对数据进行MAC运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    hKeyHandle[in]	    指定的密钥句柄
	    uiAlgID[in]	        算法标识，指定MAC加密算法
	    pucIV[in|out]	    缓冲区指针，用于存放输入和返回的IV数据
	    pucData[in]	        缓冲区指针，用于存放输出的数据明文
	    uiDataLength[in]	输出的数据明文长度
	    pucMAC[out]	        缓冲区指针，用于存放输出的MAC值
	    puiMACLength[out]	输出的MAC值长度
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	此函数不对数据进行分包处理，多包数据MAC运算由IV控制最后的MAC值。
*/
int SDF_CalculateMAC
(
	void *hSessionHandle,
	void *hKeyHandle,
	unsigned int uiAlgID,
	unsigned char *pucIV,
	unsigned char *pucData,
	unsigned int uiDataLength,
	unsigned char *pucMAC,
	unsigned int  *puiMACLength
);

/***************************杂凑运算函数************************************/

/*
原型：	
int SDF_HashInit
(
    void *hSessionHandle,
    unsigned int uiAlgID
    ECCrefPublicKey *pucPublicKey,
    unsigned char *pucID,
    unsigned int uiIDLength
);
描述：	三步式数据杂凑运算第一步。
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiAlgID[in]	        指定杂凑算法标识
	    pucPublicKey[in]	签名者的ECC公钥，产生用于ECC签名的杂凑值时有效
	    pucID[in]	        签名者的ID值，产生用于ECC签名的杂凑值时有效
	    uiIDLength[in]	    签名者的ID长度
返回值： 0	成功
	    非0	失败，返回错误代码
备注：	如果在具体的应用中，协商双方没有统一分配的ID，可以将ID设定为常量。
*/
int SDF_HashInit
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	ECCrefPublicKey *pucPublicKey,
	unsigned char *pucID,
	unsigned int uiIDLength
);

/*
原型：	
int SDF_HashUpdate
(
    void *hSessionHandle,
    unsigned char *pucData,
    unsigned int  uiDataLength
);
描述：	三步式数据杂凑运算第二步，对输入的明文进行杂凑运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    pucData[in]	        缓冲区指针，用于存放输入的数据明文
	    uiDataLength[in]	输入的数据明文长度
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_HashUpdate
(
	void *hSessionHandle,
	unsigned char *pucData,
	unsigned int  uiDataLength
);

/*
原型：	
int SDF_HashFinal
(
    void *hSessionHandle,
    unsigned char *pucHash,
    unsigned int  *puiHashLength
);
描述：	三步式数据杂凑运算第三步，杂凑运算结束返回杂凑数据并清除中间数据
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    pucHash[out]	    缓冲区指针，用于存放输出的杂凑数据
	    puiHashLength[out]	返回的杂凑数据长度
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_HashFinal
(
	void *hSessionHandle,
	unsigned char *pucHash,
	unsigned int  *puiHashLength
);

/*******************************用户文件操作函数********************************/

/*
原型：	
int SDF_CreateFile
(
    void *hSessionHandle,
    unsigned char *pucFileName，
    unsigned int uiNameLen，
    unsigned int uiFileSize
);
描述：	在密码设备内部创建用于存储用户数据的文件
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    pucFileName[in]	    缓冲区指针，用于存放输入的文件名，最大长度128字节
	    uiNameLen[in]	    文件名长度
	    uiFileSize[in]	    文件所占存储空间的长度
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_CreateFile
(
	void *hSessionHandle,
	unsigned char *pucFileName,
	unsigned int uiNameLen,
	unsigned int uiFileSize
);

/*
原型：	
int SDF_ReadFile
(
    void *hSessionHandle,
    unsigned char *pucFileName，
    unsigned int uiNameLen，
    unsigned int uiOffset,
    unsigned int *puiFileLength,
    unsigned char *pucBuffer
);
描述：	读取在密码设备内部存储用户数据的文件的内容
参数：	hSessionHandle[in]	    与设备建立的会话句柄
	    pucFileName[in] 	    缓冲区指针，用于存放输入的文件名，最大长度128字节
	    uiNameLen[in]	        文件名长度
	    uiOffset[in]	        指定读取文件时的偏移值
	    puiFileLength[in|out]	入参时指定读取文件内容的长度；出参时返回实际读取文件内容的长度
	    pucBuffer[out]	        缓冲区指针，用于存放读取的文件数据
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_ReadFile
(
	void *hSessionHandle,
	unsigned char *pucFileName,
	unsigned int uiNameLen,
	unsigned int uiOffset,
	unsigned int *puiFileLength,
	unsigned char *pucBuffer
);

/*
原型：	
int SDF_WriteFile
(
    void *hSessionHandle,
    unsigned char *pucFileName，
    unsigned int uiNameLen，
    unsigned int uiOffset,
    unsigned int uiFileLength,
    unsigned char *pucBuffer
);
描述：	向密码设备内部存储用户数据的文件中写入内容
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    pucFileName[in]	    缓冲区指针，用于存放输入的文件名，最大长度128字节
	    uiNameLen[in]	    文件名长度
	    uiOffset[in]	    指定写入文件时的偏移值
	    uiFileLength[in]	指定写入文件内容的长度
	    pucBuffer[in]	    缓冲区指针，用于存放输入的写文件数据
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_WriteFile
(
	void *hSessionHandle,
	unsigned char *pucFileName,
	unsigned int uiNameLen,
	unsigned int uiOffset,
	unsigned int uiFileLength,
	unsigned char *pucBuffer
);

/*
原型：	
int SDF_DeleteFile
(
    void *hSessionHandle,
    unsigned char *pucFileName，
    unsigned int uiNameLen
);
描述：	删除指定文件名的密码设备内部存储用户数据的文件
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    pucFileName[in]	    缓冲区指针，用于存放输入的文件名，最大长度128字节
	    uiNameLen[in]	    文件名长度
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_DeleteFile
(
	void *hSessionHandle,
	unsigned char *pucFileName,
	unsigned int uiNameLen
);

/*福建凯特定制
原型：
int SDF_ImportECCKeyPair
(
	void *hSessionHandle,
	unsigned int uiISKIndex,
	ENVELOPEDKEYBLOB *pEnvelopedKeyBlob
)
描述：	导入ECC加密密钥对
参数：	hSessionHandle[in]		与设备建立的会话句柄
		uiISKIndex[in]			密码设备内部存储ECC加密密钥对的索引值
		pEnvelopedKeyBlob[in]	ECC密钥对的对保护结构
返回值： 0	成功
		非0	失败，返回错误代码
备注：从pEnvelopedKeyBlob 中解密出ECC密钥对，导入到uiISKIndex的位置。
*/
int SDF_ImportECCKeyPair
(
	void *hSessionHandle,
	unsigned int uiISKIndex,
	ENVELOPEDKEYBLOB *pEnvelopedKeyBlob
);
/*
int SDF_GenEnvBlob
(
    void *hSessionHandle,
	unsigned long  SymmAlgID,
    ECCrefPublicKey *pucPublicKey,
    ENVELOPEDKEYBLOB *pEnvelopedKeyBlob

);
描述：	生成ECC密钥对的对保护结构
参数：   hSessionHandle[in]		与设备建立的会话句柄
        SymmAlgID[in]           对称算法标识
        pucPublicKey[in]	    ECC0号签名公钥结构
        pEnvelopedKeyBlob[out]	ECC密钥对的对保护结构
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_GenEnvBlob
(
 void *hSessionHandle,
 unsigned long  SymmAlgID,
 ECCrefPublicKey *pucPublicKey,
 ENVELOPEDKEYBLOB *pEnvelopedKeyBlob
 );
/*
int SDF_ImportECCEncKeyPair
(
	void *hSessionHandle,
	ENVELOPEDKEYBLOB *pEnvelopedKeyBlob
)
描述：	导入ECC加密密钥对
参数：	hSessionHandle[in]		与设备建立的会话句柄
		pEnvelopedKeyBlob[in]	ECC密钥对的对保护结构
返回值： 0	成功
		非0	失败，返回错误代码

*/
int SDF_ImportECCEncKeyPair
(
	void *hSessionHandle,
	ENVELOPEDKEYBLOB *pEnvelopedKeyBlob
);
/*
原型：	
int SDF_BackupMastKeyWithECC_SM9
(
	void *hSessionHandle, 
	unsigned int uiAlgID,
	unsigned int uiKeyIndex,
	ECCrefPublicKey *pucPublicKey, 
	ECCPairEnvelopedKey * pucEnvelpoedKey
);
描述：	SM9密钥对备份
参数：	hSessionHandle[in]		与设备建立的会话句柄
	    uiAlgID[in]				SM9算法机制（用于区分是加密还是签名）
	    uiKeyIndex[in]			需要备份密钥索引（0到最大索引位置）
	    pucPublicKey[in]		用于保护对称密钥的公钥
	    pucEnvelpoedKey[out]	ECC密钥对保护结构
返回值： 0	成功
	    非0	失败，返回错误代码

*/
int SDF_BackupMastKeyWithECC_SM9
(
	void *hSessionHandle, 
	unsigned int uiAlgID,
	unsigned int uiKeyIndex,
	ECCrefPublicKey *pucPublicKey, 
	ECCPairEnvelopedKey * pucEnvelpoedKey
);
/*
原型：	
int SDF_ImportMastKeyWithECC_SM9
(
	void *hSessionHandle, 
	unsigned int  uiAlgID, 
	unsigned int  uiPriKeyIndex,
	unsigned int  uiKeyIndex,
	ECCPairEnvelopedKey * pucEnvelpoedKey
);
描述：	根据算法机制导入SM9密钥对
参数：	hSessionHandle[in]	与设备建立的会话句柄
	    uiAlgID[in]	        SM9密钥算法机制（用于区分是加密还是签名）
	    uiPriKeyIndex[in]	ECC私钥索引值（用于解密保护结构中的加密的对称密钥）
	    uiKeyIndex[in]	    导入的SM9主密钥对所存储的位置
	    pucEnvelpoedKey[in]	ECC密钥保护结构
返回值： 0	成功
	    非0	失败，返回错误代码
*/
int SDF_ImportMastKeyWithECC_SM9
(
	void *hSessionHandle, 
	unsigned int  uiAlgID, 
	unsigned int  uiPriKeyIndex,
	unsigned int  uiKeyIndex,
	ECCPairEnvelopedKey * pucEnvelpoedKey
);

//征求意见稿
/*
原型：	
int SDF_ExportSignMasterPublicKey_SM9
(
    HANDLE hSessionHandle,
    unsigned int uiMasterKeyindex,
    FM_SM9_EncDecMasterPublicKey *pEncMastPubKey
);
描述：	导出密码设备内部存储的指定索引位置的加密主公钥
参数：	hSessionHandle[in]	    与设备建立的会话句柄
		uiMasterKeyindex[in]	内部加密主密钥索引
		pEncMastPubKey[out]	    返回的加密主公钥
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_ExportSignMasterPublicKey_SM9
(
	void *hSessionHandle,
	unsigned int uiMasterKeyindex,
	SM9SignMasterPublicKey *pEncMastPubKey
);

/*
原型：	
int SDF_ExportEncMasterPublicKey_SM9
(
    HANDLE hSessionHandle,
    ULONG uiMasterKeyindex,
    SM9EncMasterPublicKey *pEncMastPubKey
);
描述：	导出密码设备内部存储的指定索引位置的加密主公钥
参数：	hSessionHandle[in]	    与设备建立的会话句柄
		uiMasterKeyindex[in]	内部加密主密钥索引
		pEncMastPubKey[out]	    返回的加密主公钥
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_ExportEncMasterPublicKey_SM9
(
	void *hSessionHandle,
	unsigned int uiMasterKeyindex,
	SM9EncMasterPublicKey *pEncMastPubKey
);

/*
原型：	
int SDF_ExportUserID_SM9 
(
    HANDLE hSessionHandle,
    ULONG uiKeyIndex,
    BYTE  *pucUserID,
    ULONG *puiUserIDLen
);
描述：	导出密码设备内部存储的指定索引位置的用户标识
参数：	hSessionHandle[in]	    与设备建立的会话句柄
		uiKeyIndex[in]	        用户密钥索引
		pucUserID[out] 	        输出的用户标识缓冲区,若该项为NULL，则puiUserIDLen输出所需缓冲区长度
		puiUserIDLen[in/out]	输入为pucUserID的缓冲区长度，输出为pucUserID实际长度
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_ExportUserID_SM9
(
	void *hSessionHandle,
	unsigned int uiKeyIndex,
	unsigned char  *pucUserID,
	unsigned int *puiUserIDLen
);

/*原型：	
int SDF_GenerateEncMasterKeyPair_SM9
(
    HANDLE hSessionHandle ,
    ULONG uiAlgID,
    ULONG * uiMasterKeyIndex，
    SM9EncMasterPublicKey *pEncMasterPuclicKey
);
描述：	本函数由用户密码设备调用，生成临时加密主密钥，并用于KGC生成SM9用户密钥对保护结构。
参数：	hSessionHandle[in]	        与设备建立的会话句柄
		uiAlgID[in]	                指定算法标识
		uiMasterKeyIndex[in|out]	SM9主密钥索引
		pEncMasterPuclicKey[out]	输出的SM9主公钥数据结构
返回值： 0	成功
		非0	失败，返回错误代码
注：当输入的SM9主密钥索引值为0xFFFFFFFF时，输出的主密钥索引值由密码设备内部产生。
*/
int SDF_GenerateEncMasterKeyPair_SM9
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	unsigned int *uiMasterKeyIndex,
	SM9EncMasterPublicKey *pEncMasterPuclicKey
);

/*
原型：	
int SDF_GenerateSignUserKeyWithEMK_SM9 
(
    HANDLE hSessionHandle,
    ULONG uiMasterKeyIndex,
    BYTE *pucUserID,
    ULONG uiUserIDLen,
    SM9EncMasterPublicKey *pEncMastPublicKey,
    SM9SignEnvelopedKey *pSignEnvelopedKey
);
描述：	本函数由KGC调用，请求密码设备产生SM9用户签名密钥对并使用外部加密主公钥和用户标识封装的密钥对保护结构输出。
参数：	hSessionHandle[in]	    与设备建立的会话句柄
		uiMasterKeyIndex[in]	内部签名主密钥索引，用于生成用户签名密钥
		pucUserID[in]	        用户标识
		uiUserIDLen[in]	        用户标识长度
		pEncMastPublicKey[in]	用于密钥封装的外部加密主公钥
		pSignEnvelopedKey[out]	返回的SM9签名密钥对保护结构
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_GenerateSignUserKeyWithEMK_SM9
(
	void *hSessionHandle,
	unsigned int uiMasterKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	SM9EncMasterPublicKey *pEncMasterPublicKey,
	SM9SignEnvelopedKey *pSignEnvelopedKey
);

/*
原型：	
int SDF_GenerateEncUserKeyWithEMK_SM9 
(
    HANDLE hSessionHandle,
    ULONG uiKeyIndex,
    BYTE *pucUserID,
    ULONG uiUserIDLen,
    SM9EncMasterPublicKey *pEncMasterPublicKey,
    SM9EncEnvelopedKey *pEncEnvelopedKey
);
描述：	本函数由KGC调用，请求密码设备产生SM9加密密钥对并使用外部加密主公钥和用户标识封装的密钥对保护结构输出。
参数：	hSessionHandle[in]	    与设备建立的会话句柄
		uiMasterKeyIndex[in]	内部加密主密钥索引，用于生成用户加密密钥
		pucUserID[in]	        用户标识
		uiUserIDLen[in]	        用户标识长度
		pEncMasterPublicKey[in]	外部输入加密主公钥，用于密钥封装
		pEncEnvelopedKey[out]	返回的密钥对保护结构
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_GenerateEncUserKeyWithEMK_SM9
(
	void *hSessionHandle,
	unsigned int uiKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	SM9EncMasterPublicKey *pEncMasterPublicKey,
	SM9EncEnvelopedKey *pEncEnvelopedKey
);

/*
原型：	
int SDF_ImportSignUserKey_SM9 
(
    HANDLE hSessionHandle,
    ULONG  uiTempMasterKeyIndex,
    SM9SignEnvelopedKey *pSignEnvelpoedKey,
    ULONG  *uiUserKeyIndex
);
描述：	从外部的密钥对保护结构导入SM9用户签名密钥对并用内部加密主密钥对解封后存储到密码设备。
参数：	hSessionHandle[in]	        与设备建立的会话句柄
		uiTempMasterKeyIndex[in]	SM9临时加密主密钥索引值
		pSignEnvelpoedKey[in]	    用户签名密钥对保护结构
		uiUserKeyIndex[in|out]	    用户签名密钥索引值
返回值： 0	成功
		非0	失败，返回错误代码
注：当输入的用户签名密钥对索引值为0xFFFFFFFF时，输出的签名密钥对索引值由密码设备内部产生。
*/
int SDF_ImportSignUserKey_SM9
(
	void *hSessionHandle,
	unsigned int uiTempMasterKeyIndex,
	SM9SignEnvelopedKey *pSignEnvelpoedKey,
	unsigned int *uiUserKeyIndex
);

/*
原型：	
int SDF_ImportEncUserKey_SM9 
(
    HANDLE hSessionHandle,
    ULONG  uiTempMasterKeyIndex,
    SM9EncEnvelopedKey *pEncEnvelpoedKey，
    ULONG  *uiUserKeyIndex
);
描述：	本函数由密钥管理中心调用，从外部存储的密钥对保护结构导入SM9用户加密密钥对并用内部加密主私钥解密后存储到密码设备。
参数：	hSessionHandle[in]	        与设备建立的会话句柄
		uiTempMasterKeyIndex[in]	SM9临时加密主密钥索引值
		pEncEnvelpoedKey[in]	    用户加密密钥对保护结构
		uiUserKeyIndex[in|out]	    用户加密密钥对索引值
返回值： 0	成功
		非0	失败，返回错误代码
注：当输入的用户加密密钥对索引值为0xFFFFFFFF时，输出的加密密钥对索引值由密码设备内部产生。
*/
int SDF_ImportEncUserKey_SM9
(
	void *hSessionHandle,
	unsigned int uiTempMasterKeyIndex,
	SM9EncEnvelopedKey *pEncEnvelpoedKey,
	unsigned int *uiUserKeyIndex
);

/*
原型：	
int SDF_GenerateKeyWithEMK_SM9
(
    HANDLE hSessionHandle,
    ULONG uiKeyLen,
    SM9EncMasterPublicKey *pEncMasterPublicKey,
    BYTE * pucUserID,
    ULONG uiUserIDLen,
    SM9KeyPackage  *pKeyPackage,
    HANDLE *phKeyHandle
);
描述：	生成会话密钥并用用户标识加密的SM9密钥封装结构导出，加密主公钥由外部输入。
参数：	hSessionHandle[in]	    与设备建立的会话句柄
		uiKeyLen[in]	        对称密钥长度
		pEncMasterPublicKey[in]	外部输入的加密主公钥
		pucUserID[in]	        用户标识
		uiUserIDLen[in]	        用户标识长度
		pKeyPackage[out]	    输出的SM9密钥封装结构
		phKeyHandle[out]	    返回的密钥句柄
返回值： 0	成功
		非0	失败，返回错误代码
注：密钥封装的具体过程见GB/T 38635，密钥封装和解封装函数输入的对称密钥长度值相同。
*/
int SDF_GenerateKeyWithEMK_SM9
(
	void *hSessionHandle,
	unsigned int uiKeyLen,
	SM9EncMasterPublicKey *pEncMasterPublicKey,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	SM9KeyPackage  *pKeyPackage,
	void **phKeyHandle
);

/*
原型：	
int SDF_GenerateKeyWithIMK_SM9
(
    HANDLE hSessionHandle,
    ULONG uiKeyLen,
    ULONG uiMasterKeyIndex,
    BYTE * pucUserID,
    ULONG uiUserIDLen,
    SM9KeyPackage *pKeyPackage,
    HANDLE *phKeyHandle
);
描述：	生成会话密钥并用用户标识加密的SM9密钥封装结构导出，加密主公钥由内部索引。
参数：	hSessionHandle[in]	与设备建立的会话句柄
		uiKeyLen[in]	    对称密钥长度
		uiMasterKeyIndex[in]内部加密主公钥索引值
		pucUserID[in]	    用户标识
		uiUserIDLen[in]	    用户标识长度
		pKeyPackage[out]	输出的SM9密钥封装结构
		phKeyHandle[out]	返回的密钥句柄
返回值： 0	成功
		非0	失败，返回错误代码
注：密钥封装的具体过程见GB/T 38635，密钥封装和解封装函数输入的对称密钥长度值相同。
*/
int SDF_GenerateKeyWithIMK_SM9
(
	void *hSessionHandle,
	unsigned int uiKeyLen,
	unsigned int uiMasterKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	SM9KeyPackage *pKeyPackage,
	void **phKeyHandle
);

/*原型：	
int SDF_ImportKeyWithISK_SM9
(
    HANDLE hSessionHandle,
    ULONG  uiISKIndex,
    BYTE * uiKeyLen，
    SM9KeyPackage *pKeyPackage,
    HANDLE *phKeyHandle
);
描述：	导入会话密钥并根据指定索引用用户标识和用户加密私钥解密。
参数：
		hSessionHandle[in]	与设备建立的会话句柄
		uiISKIndex[in]	    密码设备内部存储用户加密私钥的索引值，对应于密钥封装使用的用户标识
		uiKeyLen[in]        被封装的会话密钥长度
		pKeyPackage[in]	    SM9密钥封装结构
		phKeyHandle[out]	返回的密钥句柄
返回值： 0	成功
		非0	失败，返回错误代码
注：密钥解封装的具体过程见GB/T 38635，密码设备根据密钥封装结构产生指定长度对称密钥。
*/
int SDF_ImportKeyWithISK_SM9
(
	void *hSessionHandle,
	unsigned int uiISKIndex,
	unsigned int uiKeyLen,
	SM9KeyPackage *pKeyPackage,
	void **phKeyHandle
);

/*
原型：	  
int SDF_GenerateAgreementDataWithSM9
(
    HANDLE hSessionHandle,
    ULONG  uiMasterKeyIndex,
    ULONG  uiISKIndex,
    ULONG  uiKeyBits,
    BYTE * pResponseID,
    ULONG  ulResponseIDLen,
    BYTE * pSponsorID,
    ULONG  ulSponsorIDLen,
    SM9EncMastPublicKey *pPublicKey,
    SM9EncMastPublicKey *pSponsorTempPublicKey,
    HANDLE *phAgreementHandle
);
描述：	使用SM9算法协商会话密钥，协商的发起方首先调用本函数
参数：	hSessionHandle[in]	        与设备建立的会话句柄
		uiMasterKeyIndex[in]	    内部加密主公钥索引
		uiISKIndex[in]	            发起方用户加密私钥索引
		uiKeyBits[in]	            协商后要求输出的密钥长度
		pResponseID[in]	            响应方id
		ulResponseIDLen[in]	        响应方id长度
		pSponsorID[in]	            发起方id
		ulSponsorIDLen[in]	        发起方id长度
		pSponsorTempPublicKey[out]	返回的发起方临时公钥
		phAgreementHandle[out]	    返回的协商句柄，用于计算协商密钥
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_GenerateAgreementDataWithSM9
(
	void *hSessionHandle,
	unsigned int uiMasterKeyIndex,
	unsigned int uiISKIndex,
	unsigned int uiKeyBits,
	unsigned char *pResponseID,
	unsigned int ulResponseIDLen,
	unsigned char *pSponsorID,
	unsigned int  ulSponsorIDLen,
	SM9EncMasterPublicKey *pPublicKey,
	SM9EncMasterPublicKey *pSponsorTempPublicKey,
	void **phAgreementHandle
);

/*
原型：	
int SDF_GenerateKeyWithSM9
(
    HANDLE hSessionHandle,
    HANDLE hAgreementHandle,
    SM9EncMastPublicKey *pTempPublicKey,
    HANDLE *phKeyHandle
);
描述：	使用SM9算法协商会话密钥，发起方使用自身协商句柄和响应方的协商参数计算会话密钥，同时返回会话密钥句柄。
参数：	hSessionHandle[in]	    与设备建立的会话句柄
		hAgreementHandle[in]	协商句柄
		pTempPublicKey[in]	    响应方临时公钥
		phKeyHandle[out]	    返回的密钥句柄
返回值：	0	成功
		非0	失败，返回错误代码
注：本函数由协商的发起方在获得响应方的协商参数后调用。使用SM9算法计算会话密钥的过程参见GB/T 38635。会话密钥计算完成后，协商句柄被销毁，为协商句柄分配的内存等资源也被释放。
*/
int SDF_GenerateKeyWithSM9
(
	void *hSessionHandle,
	void *hAgreementHandle,
	SM9EncMasterPublicKey *pTempPublicKey,
	void **phKeyHandle
);

/*
原型：	
int SDF_GenerateAgreementDataAndKeyWithSM9
(
    HANDLE hSessionHandle,
    ULONG  uiMasterKeyIndex,
    ULONG  uiISKIndex,
    ULONG  uiKeyBits,
    BYTE * pResponseID,
    ULONG  ulResponseIDLen,
    BYTE * pSponsorID,
    ULONG  ulSponsorIDLen,
    SM9EncMastPublicKey *pPublicKey,
    SM9EncMastPublicKey *pSponsorTempPublicKey,
    SM9EncMastPublicKey *pResponseTempPublicKey,
    HANDLE *phKeyHandle
);
描述：	使用SM9算法协商会话密钥，响应方产生协商参数并计算会话密钥，同时返回协商参数和会话密钥句柄。
参数：	hSessionHandle[in]	        与设备建立的会话句柄
		uiMasterKeyIndex[in] 	    内部加密主公钥索引
		uiISKIndex[in]	            响应方用户加密私钥索引
		uiKeyBits[in]	            协商后要求输出的密钥长度
		pResponseID[in]	            响应方id
		ulResponseIDLen[in]	        响应方id长度
		pSponsorID[in]	            发起方id
		ulSponsorIDLen[in]	        发起方id长度
		pPublicKey[in]	            发起方公钥
		pSponsorTempPublicKey[in]	发起方的临时公钥
		pResponseTempPublicKey[out]	返回的响应方临时公钥
		phKeyHandle[out]	        返回的密钥句柄
返回值：	0	成功
		非0	失败，返回错误代码
*/
int SDF_GenerateAgreementDataAndKeyWithSM9
(
	void *hSessionHandle,
	unsigned int uiMasterKeyIndex,
	unsigned int uiISKIndex,
	unsigned int uiKeyBits,
	unsigned char *pResponseID,
	unsigned int ulResponseIDLen,
	unsigned char *pSponsorID,
	unsigned int ulSponsorIDLen,
	SM9EncMasterPublicKey *pPublicKey,
	SM9EncMasterPublicKey *pSponsorTempPublicKey,
	SM9EncMasterPublicKey *pResponseTempPublicKey,
	void **phKeyHandle
);

/*
原型：	
int SDF_VerifyWithMasterEPK_SM9
(
    HANDLE hSessionHandle,
    SM9SignMasterPublicKey *pSignPublicKey,
    BYTE *pucUserID,
    ULONG uiUserIDLen,
    BYTE *pucData,
    ULONG uiDataLength,
    SM9Signature *pSignature
);
描述：	使用外部签名主公钥和用户标识对SM9签名进行验证运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
		pSignPublicKey[in]	外部输入的签名主公钥
		pucUserID[in]	    用户标识
		uiUserIDLen[in]	    用户标识的长度
		pucData[in]	        待验证签名的数据
		uiDataLength[in]	数据长度
		pSignature[in]	    待验证签名值
返回值： 0	成功
		非0	失败，返回错误代码
注：	输入数据为待签数据的SM3杂凑值。
*/
int SDF_VerifyWithMasterEPK_SM9
(
	void *hSessionHandle,
	SM9SignMasterPublicKey *pSignPublicKey,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	unsigned char *pucData,
	unsigned int uiDataLength,
	SM9Signature *pSignature
);

/*
原型：	
int SDF_VerifyWithMasterIPK_SM9
(
    HANDLE hSessionHandle,
    ULONG uiSignMasterKeyIndex,
    BYTE *pucUserID,
    ULONG uiUserIDLen,
    BYTE *pucData,
    ULONG uiDataLength,
    SM9Signature *pSignature
);
描述：	使用内部签名主公钥和用户标识对SM9签名进行验证运算
参数：	hSessionHandle[in]	        与设备建立的会话句柄
		uiSignMasterKeyIndex[in]	内部签名主公钥的索引值
		pucUserID[in]	            用户标识
		uiUserIDLen[in]	            用户标识的长度
		pucData[in]	                待验证签名的数据
		uiDataLength[in]	        数据长度
		pSignature[in]	            待验证签名值
返回值： 0	成功
		非0	失败，返回错误代码
注：	输入数据为待签数据的SM3杂凑值。
*/
int SDF_VerifyWithMasterIPK_SM9
(
	void *hSessionHandle,
	unsigned int uiSignMasterKeyIndex,
	unsigned char *pucUserID,
	unsigned int   uiUserIDLen,
	unsigned char *pucData,
	unsigned int   uiDataLength,
	SM9Signature  *pSignature
);

/*
原型：	
int SDF_InternalSignWithMasterEPK_SM9
(
    HANDLE hSessionHandle,
    SM9SignMasterPublicKey *pSignPublicKey,
    ULONG  uiISKIndex,
    BYTE *pucData,
    ULONG  uiDataLength,
    SM9Signature *pSignature
);
描述：	使用外部签名主公钥和SM9用户签名私钥对数据进行签名运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
		pSignPublicKey[in]	外部输入的签名主公钥
		uiISKIndex[in]	    内部用户签名私钥的索引值
		pucData[in]	        缓冲区指针，用于存放外部输入的待签名数据
		uiDataLength[in]	输入的数据长度
		pSignature[out]	    缓冲区指针，用于存放输出的签名值数据
返回值： 0	成功
		非0	失败，返回错误代码
注：		输入数据为待签数据的SM3杂凑值
*/
int SDF_InternalSignWithMasterEPK_SM9
(
	void *hSessionHandle,
	SM9SignMasterPublicKey *pSignPublicKey,
	unsigned int uiISKIndex,
	unsigned char *pucData,
	unsigned int uiDataLength,
	SM9Signature *pSignature
);

/*
原型：	
int SDF_EncryptWithMasterEPK_SM9
(
    HANDLE hSessionHandle,
    SM9EncMasterPublicKey *pEncPublicKey,
    BYTE *pucUserID,
    ULONG uiUserIDLen,
    ULONG ulAlgID，
    BYTE *pucIV,
    BYTE *pucData,
    ULONG uiDataLength,
    SM9Cipher *pEncData
);
描述：	使用用户标识和外部加密主公钥对数据进行加密运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
		pEncPublicKey[in]	外部输入的加密主公钥
		pucUserID[in]       用户标识
		uiUserIDLen[in]     用户标识的长度
		ulAlgID[in]         加密明文的算法标识
		pucIV[in]           输入的IV数据
		pucData[in]	        缓冲区指针，用于存放外部输入的数据
		uiDataLength[in]	输入的数据长度
		pEncData[out]	    缓冲区指针，用于存放输出的数据密文
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_EncryptWithMasterEPK_SM9
(
	void *hSessionHandle,
	SM9EncMasterPublicKey *pEncPublicKey,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	unsigned int ulAlgID,
	unsigned char *pucIV,
	unsigned char *pucData,
	unsigned int uiDataLength,
	SM9Cipher *pEncData
);

/*
原型：	
int SDF_EncryptWithMasterIPK_SM9
(
    HANDLE hSessionHandle,
    ULONG uiMasterKeyIndex,
    BYTE *pucUserID,
    ULONG uiUserIDLen,
    ULONG ulAlgID，
    BYTE *pIV,
    BYTE *pucData,
    ULONG uiDataLength,
    SM9Cipher *pEncData
);
描述：	使用用户标识和内部加密主公钥对数据进行加密运算
参数：	hSessionHandle[in]	    与设备建立的会话句柄
		uiMasterKeyIndex[in]    内部加密主公钥的索引值
		pucUserID[in]           用户标识
		uiUserIDLen[in]         用户标识的长度
		ulAlgID[in]             加密明文的算法标识
		pIV[in]                 输入的IV数据
		pucData[in]	            缓冲区指针，用于存放外部输入的数据
		uiDataLength[in]	    输入的数据长度
		pEncData[out]	        缓冲区指针，用于存放输出的数据密文
返回值： 0	成功
		非0	失败，返回错误代码
注：加密的具体过程见GB/T 38635。IV数据长度为16个字节，仅当uiAlgID为SGD_SM9_8_CBC、SGD_SM9_8_OFB、SGD_SM9_8_CFB时有效。
*/
int SDF_EncryptWithMasterIPK_SM9
(
	void *hSessionHandle,
	unsigned int uiMasterKeyIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	unsigned int ulAlgID,
	unsigned char *pIV,
	unsigned char *pucData,
	unsigned int uiDataLength,
	SM9Cipher *pEncData
);


/*
原型：	
int SDF_DecryptWithISK_SM9
(
    HANDLE hSessionHandle,
    ULONG uiISKIndex
    BYTE *pucUserID,
    ULONG uiUserIDLen
    BYTE *pucIV,
    BYTE *pucData,
    ULONG uiDataLength,
    SM9Cipher *pEncData
);
描述：	使用用户加密密钥对（包括用户私钥和用户标识）对数据进行解密运算
参数：	hSessionHandle[in]	与设备建立的会话句柄
		uiISKIndex[in]	    用户加密密钥对索引值，该密钥对包括加密私钥和用户标识
		pucUserID[in]	    用户标识
		uiUserIDLen[in]	    用户标识的长度
		ulAlgID[in]         加密明文的算法标识
		pucIV[in]	        输入的IV数据
		pEncData[in]	    缓冲区指针，用于存放输出的明文
		pucData[out]	    缓冲区指针，用于存放外部输入的密文数据
		uiDataLength[out]	输入的数据长度
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_DecryptWithISK_SM9
(
	void *hSessionHandle,
	unsigned int uiISKIndex,
	unsigned char *pucUserID,
	unsigned int uiUserIDLen,
	unsigned char *pucIV,
	SM9Cipher *pEncData,
	unsigned char *pucData,
	unsigned int *puiDataLength
);

/*
原型：	
LONG SDF_GenerateRSAKeyPairWithIPK_RSA 
(
    HANDLE hSessionHandle,
    ULONG uiIPKIndex,
    ULONG uiKeyBits,
    EnvelopedRSAKey *pucRSAKey
);
描述：	本函数由密钥管理中心调用，请求密码设备产生指定模长的RSA密钥对并使用基于内部RSA公钥的密钥对保护结构加密输出到密码设备外部存储。
参数：	hSessionHandle[in] 	与设备建立的会话句柄
		uiIPKIndex[in]      密码设备内部存储加密公钥的索引值
		uiKeyBits[in]	    指定密钥模长
		pucRSAKey[out]	    RSA密钥对保护结构
返回值： 0	成功
		非0	失败，返回错误代码
注：对RSA私钥数据结构的m、e、d、prime、pexp、coef参数加密并采用ECB模式。内部RSA公钥加密对称密钥时填充方式按照PKCS#1 v1.5的要求进行。
*/
int SDF_GenerateRSAKeyPairWithIPK_RSA
(
	void *hSessionHandle,
	unsigned int  uiIPKIndex,
	unsigned int  uiKeyBits,
	EnvelopedRSAKey *pucRSAKey
);

/*
原型：	
LONG SDF_GenerateRSAKeyPairWithEPK_RSA 
(
    HANDLE hSessionHandle,
    RSArefPublicKey *pucPublicKey,
    ULONG  uiKeyBits,
    EnvelopedRSAKey *pucRSAKey
);
描述：	本函数由密钥管理中心调用，请求密码设备产生指定模长的RSA密钥对并使用基于外部RSA公钥的密钥对保护结构加密输出到密码设备外部存储。
参数：	hSessionHandle[in]  与设备建立的会话句柄
		pucPublicKey [in]   输入的外部RSA公钥结构
		uiKeyBits[in]	    指定密钥模长
		pucRSAKey[out]	    RSA密钥对保护结构
返回值： 0	成功
		非0	失败，返回错误代码
注：对RSA私钥数据结构的m、e、d、prime、pexp、coef参数加密并采用ECB模式。外部RSA公钥加密对称密钥时填充方式按照PKCS#1 v1.5的要求进行。
*/
int SDF_GenerateRSAKeyPairWithEPK_RSA
(
	void *hSessionHandle,
	RSArefPublicKey *pucPublicKey,
	unsigned int uiKeyBits,
	EnvelopedRSAKey *pucRSAKey
);

/*
原型：	
LONG SDF_ImportRSAEncKeyPairWithISK_RSA 
(
    HANDLE hSessionHandle,
    EnvelopedRSAKey *pucRSAKey
    ULONG uiKeyBits,
    ULONG uiISKIndex,
    ULONG *uiIPKIndex
);
描述：	本函数由密钥管理中心调用，从外部存储的密钥对保护结构导入RSA加密密钥对并基于内部RSA私钥解密后存储到密码设备。
参数：	hSessionHandle[in]  与设备建立的会话句柄
		pucRSAKey[in]	    输入的RSA密钥对保护结构
		uiKeyBits[in]	    指定密钥模长
		uiISKIndex[in]	    密码设备内部存储加密私钥的索引值，对应于加密时的公钥
		uiIPKIndex[out]	    导入的RSA加密密钥对在密码设备内部存储的索引值
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_ImportRSAEncKeyPairWithISK_RSA
(
	void *hSessionHandle,
	EnvelopedRSAKey *pucRSAKey,
	unsigned int uiKeyBits,
	unsigned int uiISKIndex,
	unsigned int *uiIPKIndex
);


/*
原型：	
LONG SDF_ImportRSASignKeyPairWithISK_RSA 
(
    HANDLE hSessionHandle,
    EnvelopedRSAKey *pucRSAKey
    ULONG uiKeyBits,
    ULONG uiISKIndex,
    ULONG *uiIPKIndex
);
描述：	本函数由密钥管理中心调用，从外部存储的密钥对保护结构导入RSA签名密钥对并基于内部RSA私钥解密后存储到密码设备。
参数：	hSessionHandle[in]  与设备建立的会话句柄
		pucRSAKey[in]       输入的RSA密钥对保护结构
		uiKeyBits[in]       指定密钥模长
		uiISKIndex[in]	    密码设备内部存储加密私钥的索引值，对应于加密时的公钥
		uiIPKIndex[out]	    导入的RSA签名密钥对在密码设备内部存储的索引值
返回值： 0	成功
        非0	失败，返回错误代码
*/
int SDF_ImportRSASignKeyPairWithISK_RSA
(
	void *hSessionHandle,
	EnvelopedRSAKey *pucRSAKey,
	unsigned int uiKeyBits,
	unsigned int uiISKIndex,
	unsigned int *uiIPKIndex
);

/*
原型：	
LONG SDF_GenerateECCKeyPairWithIPK_ECC 
(
    HANDLE hSessionHandle,
    ULONG uiIPKIndex,
    ULONG uiKeyBits,
    EnvelopedECCKey *pucECCKey
);
描述：	本函数由密钥管理中心调用，请求密码设备产生指定位长的ECC密钥对并使用基于内部ECC公钥的密钥对保护结构加密输 出到密码设备外部存储。
参数：	hSessionHandle[in]  与设备建立的会话句柄
		uiIPKIndex[in]      密码设备内部存储加密公钥的索引值
		uiKeyBits[in]	    指定密钥位长
		pucECCKey[out]	    ECC密钥对保护结构
返回值： 0	成功
		非0	失败，返回错误代码
注：对ECC私钥采用ECB模式加密。
*/
int SDF_GenerateECCKeyPairWithIPK_ECC
(
	void *hSessionHandle,
	unsigned int uiIPKIndex,
	unsigned int uiKeyBits,
	EnvelopedECCKey *pucECCKey
);

/*
原型：	
LONG SDF_GenerateECCKeyPairWithEPK_ECC 
(
    HANDLE hSessionHandle,
    ULONG uiAlgID,
    ECCrefPublicKey *pucPublicKey,
    ULONG uiKeyBits,
    EnvelopedECCKey *pucECCKey
);
描述：	本函数由密钥管理中心调用，请求密码设备产生指定位长的ECC密钥对并使用基于外部ECC公钥的密钥对保护结构加密输出到密码设备外部存储。
参数：	hSessionHandle[in]	与设备建立的会话句柄
		uiAlgID[in]	        外部ECC公钥的算法标识
		pucPublicKey[in]    输入的外部ECC公钥结构
		uiKeyBits[in]       指定密钥位长
		pucECCKey[out]	    ECC密钥对保护结构
返回值： 0	成功
		非0	失败，返回错误代码
注：对ECC私钥采用ECB模式加密。
*/
int SDF_GenerateECCKeyPairWithEPK_ECC
(
	void *hSessionHandle,
	unsigned int uiAlgID,
	ECCrefPublicKey *pucPublicKey,
	unsigned int uiKeyBits,
	EnvelopedECCKey *pucECCKey
);

/*
原型：	
LONG SDF_ImportECCEncKeyPairWithISK_ECC 
(
    HANDLE hSessionHandle,
    EnvelopedECCKey *pucECCKey
    ULONG uiKeyBits,
    ULONG uiISKIndex,
    ULONG *uiIPKIndex
);
描述：	本函数由密钥管理中心调用，从外部存储的密钥对保护结构导入ECC加密密钥对并基于内部ECC私钥解密后存储到密码设备。
参数：	hSessionHandle[in]  与设备建立的会话句柄
		pucECCKey[in]       输入的ECC密钥对保护结构
		uiKeyBits[in]	    指定密钥位长
		uiISKIndex[in]	    密码设备内部存储加密私钥的索引值，对应于加密时的公钥
		uiIPKIndex[in|out]	导入的ECC加密密钥对在密码设备内部存储的索引值
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_ImportECCEncKeyPairWithISK_ECC
(
	void *hSessionHandle,
	EnvelopedECCKey *pucECCKey,
	unsigned int uiKeyBits,
	unsigned int uiISKIndex,
	unsigned int *uiIPKIndex
);

/*
原型：	
LONG SDF_ImportECCSignKeyPairWithISK_ECC 
(
    HANDLE hSessionHandle,
    EnvelopedECCKey *pucRSAKey
    ULONG uiKeyBits,
    ULONG uiISKIndex,
    ULONG *uiIPKIndex
);
描述：	本函数由密钥管理中心调用，从外部存储的密钥对保护结构导入ECC签名密钥对并基于内部ECC私钥解密后存储到密码设备。
参数：	hSessionHandle[in]  与设备建立的会话句柄
		pucECCKey[in]	    输入的ECC密钥对保护结构
		uiKeyBits[in]	    指定密钥位长
		uiISKIndex[in]	    密码设备内部存储加密私钥的索引值，对应于加密时的公钥
		uiIPKIndex[out]	    导入的ECC签名密钥对在密码设备内部存储的索引值
返回值： 0	成功
		非0	失败，返回错误代码
*/
int SDF_ImportECCSignKeyPairWithISK_ECC
(
	void *hSessionHandle,
	EnvelopedECCKey *pucECCKey,
	unsigned int uiKeyBits,
	unsigned int uiISKIndex,
	unsigned int *uiIPKIndex
);

#ifdef __cplusplus
}
#endif

#endif

