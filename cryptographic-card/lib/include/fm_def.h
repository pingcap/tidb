/******************************************************************************
* Copyright (c) 2014, Shandong Fisherman Information Technology Co., Ltd.
* All rights reserved.
* 文件名称: fm_def.h
* 文件描述: 渔翁公共定义头文件。
* 当前版本: 1.1.2
* 作    者:
* 创建时间: 2015-4-9
* 修改记录:
* ----------------------------------------------
*    时间    作者     描述
******************************************************************************/
#ifndef FM_DEF_H
#define FM_DEF_H

#ifdef  __cplusplus
    extern "C" {
#endif

#define FM_LITTLE_ENDIAN
//#define FM_BIG_ENDIAN

/******* 客户定制开关 ********/
//#define NANRUIXINTONG
//#define ZHUHAIHONGRUI
//#define JMJ_RSA4096
//#define WUHANSANJIANG
/*****************************/
//#define PCIE5_USE_FLASH //added by andy 2019.4.9 PCIE5.0使用flash存储对称和sm2密钥开关
//#define LOONGSON

//#define FM_UKEY_HOST //卡API支持插主机key需要打开该宏
/*********************** basic data type ************************/
#define FM_S8               char
#define FM_U8               unsigned char
#define FM_S16              short int
#define FM_U16              unsigned short int
#define FM_S32              int
#define FM_U32              unsigned int
#define FM_S64              long       /* only used in 64b os */
#define FM_U64              unsigned long  /* only used in 64b os */
#define FM_UP               unsigned long  /* sizeof(FM_UP)==sizeof(pointer) */
#define FM_F32              float
#define FM_F64              double
#define FM_VOID             void
#define FM_HANDLE           void *
#define FM_HKEY             void *
#define FM_HUSER            void *
#define FM_BOOL             unsigned int

#define FM_NULL             ((void *) 0)
#define FM_TRUE             1
#define FM_FALSE            0
#define FM_U8_INVALID       0xff
#define FM_U16_INVALID      0xffff
#define FM_U32_INVALID      0xffffffff
#define FM_HANDLE_INVALID   (FM_HANDLE)(-1)
#define FM_C                const

#define HDISK void*

#ifdef FM_WINDLL
    #define    FM_RET  FM_U32 _stdcall
    #define    FM_DLLCALL     _stdcall
#else
    #define    FM_RET  FM_U32
    #define    FM_DLLCALL
#endif

/*************** function parameter description  ****************/
#define FM_I    /* input  parameter */
#define FM_O    /* output parameter */
#define FM_B    /* both input and output parameter */

/********************* language identifier **********************/
#define FM_LAN_CN               0      /* chinese */
#define FM_LAN_EN               1      /* english */

/************************ algorithm mode ************************/
#define FM_ALGMODE_ECB          0x00000000
#define FM_ALGMODE_CBC          0x00000001
#define FM_ALGMODE_CFB          0x00000002
#define FM_ALGMODE_OFB          0x00000003
#define FM_ALGMODE_MAC          0x00000004
#define FM_ALGMODE_CTR          0x00000005
/********************* algorithm identifier *********************/
/* get alg mask */
#define FM_ALG_GETMASK(alg) (1 << ((alg) % 32))
/* symmetry */
#define FM_ALG_SSF33            0x00000000
#define FM_ALG_SCB2_S           0x00000001   /* SCB2 special */
#define FM_ALG_SCB2_G           0x00000002   /* SCB2 general */
#define FM_ALG_SM1              FM_ALG_SCB2_G
#define FM_ALG_SM6              FM_ALG_SCB2_S
#define FM_ALG_3DES             0x00000003
#define FM_ALG_AES              0x00000004
#define FM_ALG_DES              0x00000005
#define FM_ALG_RC2              0x00000006
#define FM_ALG_RC4              0x00000007
#define FM_ALG_SM4              0x00000008
#define FM_ALG_AES128           FM_ALG_AES
#define FM_ALG_AES192           0x00000009
#define FM_ALG_AES256           0x0000000a
#define FM_SYMALG_MAX           FM_ALG_AES256    /* 添加算法需要更新 */

/* asymmetry */
#define FM_ALG_RSA1024          0x00000000
#define FM_ALG_RSA2048          0x00000001
#define FM_ALG_RSA4096          0x00000002
#define FM_ALG_SM2_1            0x00000003
#define FM_ALG_SM2_2            0x00000004
#define FM_ALG_SM2_3            0x00000005
/* hash */
#define FM_ALG_MD2              0x00000000
#define FM_ALG_MD4              0x00000001
#define FM_ALG_MD5              0x00000002
#define FM_ALG_SHA1             0x00000003
#define FM_ALG_SHA256           0x00000004
#define FM_ALG_SHA384           0x00000005
#define FM_ALG_SHA512           0x00000006
#define FM_ALG_SM3              0x00000007
#define FM_ALG_SM9              0x00000008

/******************** change byte order macro *******************/
#define FM_SWAP16(s) (((s)&0xff)<<8|((s)&0xff00)>>8)
#define FM_SWAP32(u) (((u)&0xff)<<24|((u)&0xff00)<<8|((u)&0xff0000)>>8|((u)&0xff000000)>>24)
#ifdef FM_LITTLE_ENDIAN
    #define FM_H2NS(s) FM_SWAP16(s)
    #define FM_N2HS(s) FM_SWAP16(s)
    #define FM_H2NL(u) FM_SWAP32(u)
    #define FM_N2HL(u) FM_SWAP32(u)
#else
    #define FM_H2NS(s)  (s)
    #define FM_N2HS(s)  (s)
    #define FM_H2NL(u)  (u)
    #define FM_N2HL(u)  (u)
#endif

/**** error code: low 11 bit of api return value 0x000-0x7ff ****/

/* get error code macro */
#define FME_GETERR(e)       ((e) & 0x7ff)

/* general error        0x000 - 0x07f */
#define FME_OK                  0x000      /* ok */
#define FME_ERR                 0x001      /* fail */
#define FME_POK                 0x002      /* part ok */
#define FME_UNKNOWN             0x003      /* unknown error */
#define FME_NOTSUPPORT          0x004      /* not support */
#define FME_PARA                0x005      /* error parameter */
#define FME_NORIGHT             0x006      /* error right */
#define FME_BUSY                0x007      /* device busy */
#define FME_TIMEOUT             0x008      /* operation timeout */
#define FME_NOMEM               0x009      /* no mem */
#define FME_NORES               0x00a      /* no resouce */
#define FME_COMMERR             0x00b      /* communication error */
#define FME_ACCESSREG           0x00c      /* register access error */
#define FME_STACKOVER           0x00d      /* stack is overflow */
#define FME_DEVINUSE            0x00e      /* device is used now */
#define FME_SESEXCEED           0x00f      /* open session is out of range */
#define FME_DMAREADERR          0x010      /* dma read error */
#define FME_DMAWRITEERR         0x011      /* dma write error */
#define FME_CREATESYNCERR       0x012      /* create sync objcect error */
#define FME_GETSYNCERR          0x013      /* get sync objcect error */
#define FME_RELEASESYNCERR      0x014      /* release sync objcect error */
#define FME_DATALENERR          0x015      /* data length error */
#define FME_KEYLENERR           0x016      /* key length error or not support */
/* atuo test error      0x080 - 0x09f */
#define FME_AT_OK               0x080      /* auto test success */
#define FME_AT_USB              0X081      /* usb test error */
#define FME_AT_RANDOM           0X082      /* random test error */
#define FME_AT_SM1              0X083      /* sm1/scb2 alg test error */
#define FME_AT_PROGCHECK        0X084      /* program integrality test error */
#define FME_AT_STARTING         0X085      /* device is starting  */
#define FME_AT_SM2              0X086      /* sm2 alg init error */
#define FME_AT_SM2E             0X087      /* sm2e alg init error */
#define FME_AT_SM4              0X088      /* sm4 alg init error */
#define FME_AT_SM3              0X089      /* sm3 alg init error */
#define FME_AT_SM9             	0X090      /* sm9 alg init error */


/* common alg error     0x0a0 - 0x0ff */
#define FME_KEYNOTEXIST         0x0a0      /* key is not exist */
#define FME_KEYNOFREE           0x0a1      /* no free key handle */
#define FME_KEYEXCEED           0x0a2      /* key handle is out of range */
#define FME_STEPERR             0x0a3      /* alg step err(init/update/final) */

/* sym err              0x100 - 0x17f */
#define FME_IVLENERR            0x100      /* iv length error*/

/* asym err             0x180 - 0x1ff */
#define FME_ECC_NOTINIT         0x180      /* ECC not init */
#define FME_ECC_PUBKEYERR       0x181      /* ECC pubkey error */
#define FME_ECC_PRIKEYERR       0x182      /* ECC prikey error */
#define FME_ECC_SIGNERR         0x183      /* ECC sign error */
#define FME_ECC_VERIFYERR       0x184      /* ECC verify error */
#define FME_ECC_ENCRYPTERR      0x185      /* ECC encrypt error */
#define FME_ECC_DECRYPTERR      0x186      /* ECC decrypt error */
#define FME_ECC_DECVERIFYERR    0x187      /* ECC decrypt verify error */
#define FME_ECC_AGREEMENTERR    0x188

#define FME_SM9_MASTERKEY_ENCERR    	0x190      /* master enc key no exist */
#define FME_SM9_MASTERKEY_SIGNERR    	0x191      /* master sign key no exist */
#define FME_SM9_KEY_RO_ID_ERR   		0x192      /* user key or id error */
#define FME_SM9_ENCRYPTERR      		0x193      /* SM9 encrypt error */
#define FME_SM9_DECRYPTERR      		0x194      /* SM9 decrypt error */
#define FME_SM9_SIGNERR      			0x195      /* SM9 sign error */
#define FME_SM9_VERIFYERR      			0x196      /* SM9 verify error */
#define FME_SM9_SIGN_IDERR      		0x197      /* SM9 sign id not save */
#define FME_SM9_ENC_IDERR      			0x198      /* SM9 enc id not save */
#define FME_SM9_AGREEMENTERR    		0x199	   /* SM9 agreement error */
#define FME_SM9_PUBMASTKEYERR    		0x19a	   /* SM9 agreement pub mast key error */

/* hash err             0x200 - 0x23f */
#define FME_SM3_IDLENERR        0x200      /* SM3 user'ID length is out of range */

/* file system err      0x240 - 0x27f */
#define FME_FILE_NOTINIT        0x240      /* file system is not init */
#define FME_FILE_DIRDEPTH       0x241      /* dir nested too deep */
#define FME_FILE_DIRNOTEXIST    0x242      /* dir is not exist */
#define FME_FILE_FILENOTEXIST   0x243      /* file is not exist */
#define FME_FILE_DIREXIST       0x244      /* dir has already exist */
#define FME_FILE_FILEEXIST      0x245      /* file has already exist */
#define FME_FILE_DIRNUMEXCEED   0x246      /* dir number is out of range */
#define FME_FILE_FILENUMEXCEED  0x247      /* file number is out of range */
#define FME_FILE_NOSPACE        0x248      /* file space is not enough */
#define FME_FILE_OPRANGE        0x249      /* file operation is out of range */
#define FME_FLASH_TIMEOUT       0x260      /* flash operation is timeout */
#define FME_FLASH_WRITEERR      0x261      /* flash write error */
#define FME_FLASH_READERR       0x262      /* flash read error */
#define FME_FLASH_OPRANGE       0x263      /* flash operation is out of range */
#define FME_EE_TIMEOUT          0x264      /* eeprom operation is timeout */
#define FME_EE_WRITEERR         0x265      /* eeprom write error  */
#define FME_EE_READERR          0x266      /* eeprom read error */
#define FME_EE_OPRANGE          0x267      /* eeprom operation is out of range */

/* user err             0x280 - 0x2bf  */
#define FME_USER_NOTEXIST       0x280      /* user is not exist */
#define FME_USER_EXIST          0x281      /* user has already exist */
#define FME_USER_EXCEED         0x282      /* user number is out of range */
#define FME_USER_PINERR         0x283      /* user pin err */
#define FME_USER_STEPERR        0x284      /* backup step err */
#define FME_USER_OPENDEVERR     0x285      /* open user dev err */
#define FME_USER_GETDEVINFOERR  0x286      /* get user dev info err */
#define FME_USER_WRITEDEVERR    0x287      /* write user dev mem err */
#define FME_USER_READDEVERR     0x288      /* read user dev mem err */
#define FME_USER_NOLOG          0x289      /* user is not login */

/* network err             0x2c0 - 0x2ff  */
#define FME_NET_NOCONNECT                   0x2c0               /*can not get connect */
#define FME_NET_SENDERR                     0x2c1           /*send data error */
#define FME_NET_RECVERR                     0x2c2           /*receive data error */
#define FME_NET_SOCKETPOOLFREEERR   0x2c3           /*free socket pool error */

/* debug err            0x2c0 - 0x2ff  */

/********************* config releated macro ********************/
/* cpu and os platform type */
//#define FMCFG_OS_WINDOWS
#define FMCFG_OS_LINUX
//#define FMCFG_OS_ANDROID
//#define FMCFG_OS_DSP
//#define FMCFG_OS_COS

/* product type */
//#define FMCFG_TYPE_SJK0809  /* PCI Express Crypto PCI Card */
#define FMCFG_TYPE_SJK0810  /* PCI Crypto PCI Card */
//#define FMCFG_TYPE_SJK0918  /* USB Key */
//#define FMCFG_TYPE_SJJ1002  /* SCSI Key */

/* compile version */
//#define FMCFG_VER_DEBUG     /* debug version */
#define FMCFG_VER_RELEASE   /* release version */

/*************************** dev type ***************************/
#define FM_DEV_TYPE_SJK0809   1
#define FM_DEV_TYPE_SJK0810   2
#define FM_DEV_TYPE_SSX1104   3
#define FM_DEV_TYPE_SJK1150   4
#define FM_DEV_TYPE_SJJ1002   5
#define FM_DEV_TYPE_SSX1208   6

/********************** open device flag ************************/
#define FM_OPEN_EXCLUSIVE     0x00000001  /* exclusive open device */
#define FM_OPEN_MULTITHREAD   0x00000002  /* device support multi thread. only used by user api */
#define FM_OPEN_MULTIPROCESS  0x00000004  /* device support multi process only used by user api */
#define FM_OPEN_INT           0x00000008  /* host and device communicate by interrupt. only used by kernel api */
#define FM_OPEN_SCH           0x00000010  /* host and device communicate by poll. only used by kernel api  */
#define FM_OPEN_SHARE         0x00000020  /* share open device */
#define FM_OPEN_ASYNC         0x00000040  /* async call mode. only used by kernel api  */
#define FM_OPEN_FMCS          0x00000080  /* only for fisherman crypto server */

/************************* device info **************************/
#define FM_DEVINFO_ISSUER_LEN   16
#define FM_DEVINFO_DEVICE_LEN   16
#define FM_DEVINFO_SERIAL_LEN   16

typedef struct tagDeviceInfoSt
{
    FM_U32 u32State;                                /* 设备状态 */
                                                    // 其他，未初始化
    FM_U8  au8IssuerName[FM_DEVINFO_ISSUER_LEN];    /* 生产厂商名称 */
    FM_U8  au8DeviceName[FM_DEVINFO_DEVICE_LEN];    /* 型号 */
    FM_U8  au8DeviceSerial[FM_DEVINFO_SERIAL_LEN];  /* 编号 */
    FM_U32 u32DeviceVersion;                        /* 内部软件的版本号 */
    FM_U32 au32SymAlgMask[4];                       /* 所支持的对称算法 */
    FM_U32 au32AsymAlgMask[4];                      /* 所支持的非对称的算法 */
    FM_U32 au32HashAlgMask[4];                      /* 所支持的杂凑算法 */
    FM_U32 au32SymKeyNum[4];                        /* 对称密钥数目 低16位是永久密钥数目，高16位是临时密钥数目 */
    FM_U32 au32AsymKeyNum[4];                       /* 非对称密钥数目 低16位是永久密钥数目，高16位是临时密钥数目  */
    FM_U32 u32FileSize;                             /* 支持文件存储空间 */
    FM_U16 u16DirNum;                               /* 支持目录的数目 */
    FM_U16 u16FileNum;                              /* 支持文件的数目 */
}FM_DEV_INFO, *PFM_DEV_INFO; //144字节


/************************* key handle ***************************/
#define FM_HKEY_TO_HOST     (FM_HANDLE)0x01ffffff  /* key is not storage in dev */
#define FM_HKEY_FROM_HOST   (FM_HANDLE)0x02ffffff  /* use host import temp key */
#define FM_HKEY_BYDEV_PERM  (FM_HANDLE)0x03ffffff  /* key handle created by dev, permanent storage in device */
#define FM_HKEY_BYDEV_TEMP  (FM_HANDLE)0x83ffffff  /* key handle created by dev, temporary storage in device */
#define FM_HKEY_MEM_MASK               0x80000000  /* the high bit equal to 1, temporary storage in device */

/***************************** RSA ******************************/
/* len */
#ifdef JMJ_RSA4096
#define FM_RSA_MAX_BITS     4096
#define FM_RSA_MAX_LEN      512
#define FM_RSA_MAX_PLEN     256
#define FM_RSA_MAX_KEYNUM   384
#else
#define FM_RSA_MAX_BITS     2048
#define FM_RSA_MAX_LEN      256
#define FM_RSA_MAX_PLEN     128
#define FM_RSA_MAX_KEYNUM   768
#endif

#define FM_RSA_MAX_BITS_4096     4096
#define FM_RSA_MAX_LEN_4096      512
#define FM_RSA_MAX_PLEN_4096     256

/* public Key size=516byte */
typedef struct tagRSAPublicKeySt
{
     FM_U32 bits;                      /* modulus bit length */
     FM_U8 m[FM_RSA_MAX_LEN];          /* modulus N, N=P*Q */
     FM_U8 e[FM_RSA_MAX_LEN];          /* public exponent E */
}FM_RSA_PublicKey, *PFM_RSA_PublicKey;

/* private Key size=1412byte */
typedef struct tagRSAPrivateKeySt
{
     FM_U32 bits;                      /* modulus bit length */
     FM_U8 m[FM_RSA_MAX_LEN];          /* modulus N, N=P*Q */
     FM_U8 e[FM_RSA_MAX_LEN];          /* public exponent E */
     FM_U8 d[FM_RSA_MAX_LEN];          /* private exponent D, D=(E^-1)mod(P-1)(Q-1), now not use */
     FM_U8 prime[2][FM_RSA_MAX_PLEN];  /* prime P and Q, P>Q */
     FM_U8 pexp[2][FM_RSA_MAX_PLEN];   /* Dp,Dq, Dp=D mod(P-1),Dq=D mod(Q-1) */
     FM_U8 coef[FM_RSA_MAX_PLEN];      /* Q^-1 mod P  */
}FM_RSA_PrivateKey, *PFM_RSA_PrivateKey;

typedef struct tagRSAPublicKeySt_4096
{
     FM_U32 bits;                      /* modulus bit length */
     FM_U8 m[FM_RSA_MAX_LEN_4096];          /* modulus N, N=P*Q */
     FM_U8 e[FM_RSA_MAX_LEN_4096];          /* public exponent E */
}FM_RSA_PublicKey_4096, *PFM_RSA_PublicKey_4096;

/* private Key size=1412byte */
typedef struct tagRSAPrivateKeySt_4096
{
     FM_U32 bits;                      /* modulus bit length */
     FM_U8 m[FM_RSA_MAX_LEN_4096];          /* modulus N, N=P*Q */
     FM_U8 e[FM_RSA_MAX_LEN_4096];          /* public exponent E */
     FM_U8 d[FM_RSA_MAX_LEN_4096];          /* private exponent D, D=(E^-1)mod(P-1)(Q-1), now not use */
     FM_U8 prime[2][FM_RSA_MAX_PLEN_4096];  /* prime P and Q, P>Q */
     FM_U8 pexp[2][FM_RSA_MAX_PLEN_4096];   /* Dp,Dq, Dp=D mod(P-1),Dq=D mod(Q-1) */
     FM_U8 coef[FM_RSA_MAX_PLEN_4096];      /* Q^-1 mod P  */
}FM_RSA_PrivateKey_4096, *PFM_RSA_PrivateKey_4096;

/***************************** ECC ******************************/
/* len */
#define FM_ECC_MAX_BITS      256
#define FM_ECC_MAX_LEN       ((FM_ECC_MAX_BITS+7)/8)
#define FM_ECC_MAX_INBUF_LEN 160

#define FM_SYM_MAX_KEYNUM    1024
#define FM_ECC_MAX_KEYNUM    1024
/* public Key */
typedef struct tag_ECC_PublicKey_St
{
     FM_U32 bits;                      /* modulus bit length */
     FM_U8 x[FM_ECC_MAX_LEN];          /* x */
     FM_U8 y[FM_ECC_MAX_LEN];          /* y */
}FM_ECC_PublicKey, *PFM_ECC_PublicKey;
/* private Key */
typedef struct tag_ECC_PrivateKey_St
{
     FM_U32 bits;                      /* modulus bit length */
     FM_U8  D[FM_ECC_MAX_LEN];         /* PrivateKey */
}FM_ECC_PrivateKey, *PFM_ECC_PrivateKey;

/* ECC Signature */
typedef struct tag_ECC_Signature_St
{
     FM_U8 r[FM_ECC_MAX_LEN];          /* r */
     FM_U8 s[FM_ECC_MAX_LEN];          /* s */
}FM_ECC_Signature, *PFM_ECC_Signature;

typedef struct tag_ECC_Cipher_st
{
    FM_U32 Clength;            /*加密数据长度*/
    FM_U8  x[FM_ECC_MAX_LEN];  /*与y组成椭圆曲线上的点(x,y)*/
    FM_U8  y[FM_ECC_MAX_LEN];  /*与x组成椭圆曲线上的点(x,y)*/
    FM_U8  C[FM_ECC_MAX_INBUF_LEN];             /*加密数据*/
    FM_U8  M[FM_ECC_MAX_LEN];  /*预留,用于支持带MAC输出的ECC算法*/
}FM_ECC_Cipher, *PFM_ECC_Cipher;

typedef struct tag_ECC_Cipher_b_st
{
    FM_U32 Clength;            /*加密数据长度*/
    FM_U8  x[FM_ECC_MAX_LEN];  /*与y组成椭圆曲线上的点(x,y)*/
    FM_U8  y[FM_ECC_MAX_LEN];  /*与x组成椭圆曲线上的点(x,y)*/
    FM_U8  M[FM_ECC_MAX_LEN];  /*预留,用于支持带MAC输出的ECC算法*/
}FM_ECC_Cipher_B, *PFM_ECC_Cipher_B;

/* ECC curve data */
typedef struct tag_ECC_curve_data_st
{
    FM_U8  p[FM_ECC_MAX_LEN];   /*素数P*/
    FM_U8  a[FM_ECC_MAX_LEN];   /*参数a*/
    FM_U8  b[FM_ECC_MAX_LEN];   /*参数b*/
    FM_U8  x[FM_ECC_MAX_LEN];   /**/
    FM_U8  y[FM_ECC_MAX_LEN];   /**/
    FM_U8  N[FM_ECC_MAX_LEN];   /**/
    FM_U32 bits;
}FM_ECC_CURVE_DATA, *PFM_ECC_CURVE_DATA;

typedef struct
{
    FM_U32 h0,h1,h2,h3,h4;
    FM_U32 Nl,Nh;
    FM_U32 data[16];
    FM_U32 num;
    FM_U32 len;
    FM_U8  hash[32];
}FM_CPC_SHA1_CTX, *PFM_CPC_SHA1_CTX;

typedef struct
{
    FM_U32 h[8];
    FM_U32 Nl,Nh;
    FM_U32 data[16];
    FM_U32 num;
    FM_U32 md_len;
}FM_CPC_SHA256_CTX, *PFM_CPC_SHA256_CTX;

typedef struct
{
    FM_U8  u8TempData[64];
    FM_U32 u32TempDataLen;
    FM_U32 u32IV[8];
    FM_U32 Nl,Nh;
    FM_U32 u32DateLen;
    FM_U8  u8ID[128];
    FM_U32 u32IDLen;
    FM_ECC_PublicKey EccPubkey;
}FM_CPC_SM3_CTX, *PFM_CPC_SM3_CTX;
/***************************** config ***************************/
/*软硬实现(0 软;1硬件)*/
typedef struct _ALG_STATUE
{
	unsigned int GENRSA1024;
	unsigned int RSAENC1024;
	unsigned int GENRSA2048;	
	unsigned int RSAENC2048;
	unsigned int GENRSA4096;	
	unsigned int RSAENC4096;	
	unsigned int GENECC;
	unsigned int ECCENC;
	unsigned int ECCSIGN;
	unsigned int SM1;
	unsigned int SM4;
	unsigned int DES;
	unsigned int DES3;
	unsigned int AES;
	unsigned int RC4;
	unsigned int MD5;
	unsigned int SHA1;
	unsigned int SHA256;
	unsigned int SHA512;
	unsigned int SM3;
}ALG_STATUE, *PALG_STATUE;

/*Server config data */
/*len = 324 ; */
typedef struct tag_Sof_Config_st
{
	FM_U32 initflag; 		//是否已经初始化[INIT] 4
	FM_U32 initClose;   	//是否关闭初始化[INIT] 4
	FM_U32 typeInterface;	//flash类型     [INIT] 4

	FM_U32 cardType;        //卡类型 [CARDTYPE] 4
	FM_U32 caviumSuport;	//是否支持加速卡[CAVIUM] 4
	FM_U32 cardCount; 		//卡的数量[CARDCOUNT] 4

	FM_U32 rsaNum;			//rsa 密钥数[KEYNUM]  4
	FM_U32 sm2Num;			//sm2密钥数[KEYNUM] 4
	FM_U32 symNum;			//sym密钥数[KEYNUM] 4
// 	FM_U32 sm9Num;			//sm9用户密数[KEYNUM] 4
	
	FM_U8 alg[128];			//支持的算法[ALG]  128
	ALG_STATUE algStatue;	//各类算法的软硬选择[H_S] 20*4

	FM_U8 manufacturer[20];	//制造商
	FM_U8 hardwareinfo[20];	//硬件信息
	FM_U8 softwareinfo[20];	//软件信息
	FM_U8 num[20];          //序列号
	
}FM_SOF_CONFIG, *PFM_SOF_CONFIG;
//added by andy 2018.12.06
/***************************** SM9 ******************************/
//#define API_SM9_SOFT

#define		SM9_SIGN			1//SM9签名验签
#define		SM9_ENCRYPT			2//SM9加解密
#define     SM9_EXCHANGE        3
#define 	FM_SM9_MAX_BITS		256
#define 	FM_SM9_MAX_LEN		((FM_SM9_MAX_BITS+7)/8)
//#define 	FM_SM9_MAX_MASTER_PRI_LEN	32
//#define 	FM_SM9_MAX_ENC_MASTER_PUB_LEN 64
//#define 	FM_SM9_MAX_SIGN_MASTER_PUB_LEN 128
#define 	FM_SM9_MAX_INBUF_LEN 255
#define 	FM_SM9_MAX_USER_PUBKEY_LEN 255
//#define 	FM_SM9_MAX_ENC_USER_PRIKEY_LEN	128
//#define 	FM_SM9_MAX_SIGN_USER_PRIKEY_LEN	64
//#define 	FM_SM9_MAX_GEN_LEN	32
//#define		FM_SM9_MAX_C1_LEN	64
/* master private Key */
typedef struct tag_SM9_MasterPrivateKey_St {
	FM_U32 bits; /* modulus bit length */
	FM_U8 s[FM_SM9_MAX_LEN];/* PrivateKey */
} FM_SM9_MasterPrivateKey, *PFM_SM9_MasterPrivateKey;
/*  encrypt master public Key */
typedef struct tag_SM9_EncDecMasterPublicKey_St {
	FM_U32 bits; /* modulus bit length */
	FM_U8 x[FM_SM9_MAX_LEN];
	FM_U8 y[FM_SM9_MAX_LEN];
} FM_SM9_EncDecMasterPublicKey, *PFM_SM9_EncDecMasterPublicKey;
/*  sign master public Key */
typedef struct tag_SM9_SignVerifyMasterPublicKey_St {
	FM_U32 compressType;/*暂未提供compress type while 2,3 ya yb invalid ,while 4 use ya yb*/
	FM_U32 bits; /* modulus bit length */
	FM_U8 xa[FM_SM9_MAX_LEN];
	FM_U8 xb[FM_SM9_MAX_LEN];
	FM_U8 ya[FM_SM9_MAX_LEN];
	FM_U8 yb[FM_SM9_MAX_LEN];
} FM_SM9_SignVerifyMasterPublicKey, *PFM_SM9_SignVerifyMasterPublicKey;
//
/* user public Key */
typedef struct tag_SM9_UserPublicKey_St {
	FM_U32 len; /* modulus bit length */
	FM_U8 data[FM_SM9_MAX_USER_PUBKEY_LEN];
} FM_SM9_UserPublicKey, *PFM_SM9_UserPublicKey;
/*user  encdec private Key */
typedef struct tag_SM9_UserEncPrivateKey_St {
	FM_U32 compressType;/*暂未提供compress type while 2,3 ya yb invalid ,while 4 use ya yb*/
	FM_U32 bits; /* modulus bit length */
	FM_U8 xa[FM_SM9_MAX_LEN]; /* PrivateKey */
	FM_U8 xb[FM_SM9_MAX_LEN];
	FM_U8 ya[FM_SM9_MAX_LEN];
	FM_U8 yb[FM_SM9_MAX_LEN];
} FM_SM9_UserEncPrivateKey, *PFM_SM9_UserEncPrivateKey;
/*user  sign private Key */
typedef struct tag_SM9_UserSignPrivateKey_St {
	FM_U32 bits; /* modulus bit length */
	FM_U8 x[FM_SM9_MAX_LEN]; /* PrivateKey */
	FM_U8 y[FM_SM9_MAX_LEN];
} FM_SM9_UserSignPrivateKey, *PFM_SM9_UserSignPrivateKey;
/* SM9 Signature */
typedef struct tag_SM9_Signature_St {
	FM_U8 h[FM_SM9_MAX_LEN];	 /* h */
	FM_U8 x[FM_SM9_MAX_LEN]; 	/* s x 32*/
	FM_U8 y[FM_SM9_MAX_LEN]; 	/* s y 32*/
} FM_SM9_Signature, *PFM_SM9_Signature;
/* SM9 Cipher */
typedef struct tag_SM9_Cipher_st {
	FM_U32 enType;	/*加密方式 暂未提供*/
	FM_U8 x[FM_SM9_MAX_LEN];//C1 x 32
	FM_U8 y[FM_SM9_MAX_LEN];//C1 y 32
	FM_U8 h[FM_SM9_MAX_LEN];//C3 32
	FM_U32 L; /*加密数据长度*/
	FM_U8 C[FM_SM9_MAX_INBUF_LEN];/*密文*/
} FM_SM9_Cipher, *PFM_SM9_Cipher;

typedef struct tag_SM9_KeyPackage_st {
	unsigned char k[FM_SM9_MAX_LEN];
	unsigned char x[FM_SM9_MAX_LEN];	
    unsigned char y[FM_SM9_MAX_LEN];
} FM_SM9_KeyPackage, *PFM_SM9_KeyPackage;


typedef struct tag_SM9_HashVal_st
{
	unsigned int  bits;
	unsigned char h[FM_SM9_MAX_LEN];	
} FM_SM9_HashVal, *PFM_SM9_HashVal;

typedef struct tag_ZUC_MacCtx
{
	unsigned int  len;    // 余数
	unsigned char data[4];// 余数数据
	unsigned char mac[4];
	unsigned char s[64];
	unsigned char r[32];
} FM_ZUC_MacCtx, *PFM_ZUC_MacCtx;

/***************************** pin ******************************/
/* len */
#define FM_PIN_MAXLEN         16  /* pin max length */
#define FM_PIN_MINLEN         6   /* pin min length */
#define FM_PIN_MAXRETRY       6   /* max retry times */
/* pin type */
#define FM_PIN_ADMIN          1
#define FM_PIN_OPER           2
/* change type */
#define FM_PIN_CHANGEOPER     1   /* change operator pin */
#define FM_PIN_CHANGEADMIN    2   /* change administrator pin */
#define FM_PIN_UNBLOCKOPER    3   /* unblock operator pin */

/************************* authenticate *************************/
#define FM_INTAUTH            1   /* internal authenticate */
#define FM_EXTAHTH            2   /* external authenticate */

/*********************** get/set info flag **********************/
/*  */
#define FM_INFO_STATE            0x0001
/* dev info */
#define FM_INFO_VENDOR           0x0101
#define FM_INFO_DEVTYPE          0x0102
#define FM_INFO_DEVNAME          0x0103
#define FM_INFO_SERIAL           0x0104
/* dev version */
#define FM_INFO_HWVER            0x0201
#define FM_INFO_FWVER            0x0202
#define FM_INFO_DRVVER           0x0203
#define FM_INFO_APIVER           0x0204
/* dev alg */
#define FM_INFO_SYMALG           0x0301
#define FM_INFO_ASYMALG          0x0302
#define FM_INFO_HASHALG          0x0303
/* sym alg key */
#define FM_INFO_SYMKEY_TEMP      0x0401
#define FM_INFO_SYMKEY_PERM      0x0402
#define FM_INFO_SYMKEYSM1_TEMP   0x0403
#define FM_INFO_SYMKEYSM1_PERM   0x0404
#define FM_INFO_SYMKEYSM6_TEMP   0x0405
#define FM_INFO_SYMKEYSM6_PERM   0x0406
#define FM_INFO_SYMKEYSSF33_TEMP 0x0407
#define FM_INFO_SYMKEYSSF33_PERM 0x0408
/* asym alg key */
#define FM_INFO_ASYMKEY_TEMP     0x0501
#define FM_INFO_ASYMKEY_PERM     0x0502
#define FM_INFO_ASYMKEYRSA_TEMP  0x0503
#define FM_INFO_ASYMKEYRSA_PERM  0x0504
#define FM_INFO_ASYMKEYECC_TEMP  0x0505
#define FM_INFO_ASYMKEYECC_PERM  0x0506

/* file */
#define FM_INFO_FILESYSSIZE      0x0601   /* file systme all space */
#define FM_INFO_FILESIZE         0x0602   /* one file size */
#define FM_INFO_DIRNUM           0x0603
#define FM_INFO_FILENUM          0x0604
/* user */

/* cert */
#define FM_CERT_ENC       1
#define FM_CERT_SIGN      2
#define FM_KEYNUM_ENC     3
#define FM_KEYNUM_SIGN    4
#define FM_CONT_TYPE      5

#define FM_RSA_CERT_ENC           1
#define FM_RSA_CERT_SIGN          2
#define FM_RSA_KEYNUM_ENC         3
#define FM_RSA_KEYNUM_SIGN        4
#define FM_ECC_CERT_ENC           5
#define FM_ECC_CERT_SIGN          6
#define FM_ECC_KEYNUM_ENC         7
#define FM_ECC_KEYNUM_SIGN        8
#define FM_EMPTY_RSA_CONTAINER    9
#define FM_EMPTY_ECC_CONTAINER    10

#define FM_CONTAINER_TYPE_RSA 0
#define FM_CONTAINER_TYPE_ECC 1

#define FM_MIN(a,b) ((a) > (b) ?  (b) : (a))
#define FM_MAX(a,b) ((a) > (b) ?  (a) : (b))

/* waitfor event */
#define FM_WAITFOR 0
#define FM_SETEVENT 1
#define FM_RESETEVENT 2

/****basic data type for linux*****/
#ifdef FMCFG_OS_LINUX
    #define HANDLE            void *
    #define DWORD             unsigned int
    #define PDWORD            unsigned int *
    #define PVOID             void *
    #define BYTE              unsigned char
    #define PBYTE             unsigned char *
    #define WORD              unsigned short
    #define BOOL              int
#endif

/****KEY的日志区与隐藏区相关常量****/
#define FM_DISK_LOG_SIZE  10    //单位：MB
#define FM_DISK_HID_ALL   40    //单位：MB
#define FM_DISK_HID_STARTS   FM_DISK_LOG_SIZE * 1024 * 1024 / 512    //隐藏区的起始扇区号
#define FM_DISK_LOG_SECTORS  FM_DISK_HID_STARTS    //日志区的起始扇区号

/********tfcard兼容linux宏定义********/
#ifdef FMCFG_OS_WINDOWS
#define FM_HDEV
#define FM_PHDEV
#else
#define FM_HDEV (FM_S32)(FM_S64)
#define FM_PHDEV (FM_S32 *)(FM_S64 *)
#endif

#ifdef  __cplusplus
    }
#endif  /* #ifdef  __cplusplus */

#endif  /* #ifndef FM_DEF_H */

