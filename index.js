#!/usr/bin/env node

// 读取 .env：部分平台(如 botkeep)的 Environment 页面只把变量写进 .env 文件，不会自动注入进程环境。
// 已存在的系统环境变量优先，不会被 .env 覆盖。
const ENV_LOADED = [];
try {
  const _fs = require('fs'), _path = require('path');
  for (const envFile of [_path.join(process.cwd(), '.env'), _path.join(__dirname, '.env')]) {
    if (!_fs.existsSync(envFile)) continue;
    _fs.readFileSync(envFile, 'utf8').split(/\r?\n/).forEach((line) => {
      if (/^\s*#/.test(line)) return;
      const m = line.match(/^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$/);
      if (!m) return;
      let v = m[2];
      if ((v.startsWith('"') && v.endsWith('"') && v.length >= 2) || (v.startsWith("'") && v.endsWith("'") && v.length >= 2)) v = v.slice(1, -1);
      if (process.env[m[1]] === undefined) { process.env[m[1]] = v; ENV_LOADED.push(m[1]); }
    });
  }
} catch (e) { /* 忽略 */ }

const http = require("http");
const https = require("https");
const net = require("net");
const axios = require("axios");
const os = require('os');
const fs = require("fs");
const path = require("path");
const crypto = require('crypto');
const { promisify } = require('util');
const { exec: execCommand, execSync } = require('child_process');
const exec = promisify(execCommand);
const dns = require('dns');
const UPLOAD_URL = process.env.UPLOAD_URL || '';      // 节点或订阅自动上传地址,需填写部署Merge-sub项目后的首页地址,例如：https://merge.xxx.com
const PROJECT_URL = process.env.PROJECT_URL || '';    // 需要上传订阅或保活时需填写项目分配的url,例如：https://google.com
const AUTO_ACCESS = process.env.AUTO_ACCESS || false; // false关闭自动保活，true开启,需同时填写PROJECT_URL变量
const FILE_PATH = process.env.FILE_PATH || '.npm';    // 运行目录,sub节点文件保存目录
const SUB_PATH = process.env.SUB_PATH || 'sub';       // 订阅路径
const PORT = process.env.SERVER_PORT || process.env.PORT || 3000;        // http服务订阅端口
const UUID = process.env.UUID || '9afd1229-b893-40c1-84dd-51e7ce204913'; // 使用哪吒v1,在不同的平台运行需修改UUID,否则会覆盖
const NEZHA_SERVER = process.env.NEZHA_SERVER || '';        // 哪吒v1填写形式: nz.abc.com:8008  哪吒v0填写形式：nz.abc.com
const NEZHA_PORT = process.env.NEZHA_PORT || '';            // 使用哪吒v1请留空，哪吒v0需填写
const NEZHA_KEY = process.env.NEZHA_KEY || '';              // 哪吒v1的NZ_CLIENT_SECRET或哪吒v0的agent密钥
const ARGO_DOMAIN = process.env.ARGO_DOMAIN || '';          // 固定隧道域名,留空即启用临时隧道
const ARGO_AUTH = process.env.ARGO_AUTH || '';              // 固定隧道密钥json或token,留空即启用临时隧道,json获取地址：https://json.zone.id
const ARGO_PORT = process.env.ARGO_PORT || 8001;            // 固定隧道端口,使用token需在cloudflare后台设置和这里一致
const S5_PORT = process.env.S5_PORT || '';                  // socks5端口，支持多端口的可以填写，否则留空
const HY2_PORT = process.env.HY2_PORT || '';                // hy2端口，支持多端口的可以填写，否则留空
const REALITY_PORT = process.env.REALITY_PORT || '';        // reality端口，支持多端口的可以填写，否则留空
const CFIP = process.env.CFIP || 'saas.sin.fan';            // 节点优选域名或优选ip
const CFPORT = process.env.CFPORT || 443;                   // 节点优选域名或优选ip对应的端口
const NAME = process.env.NAME || '';                        // 节点名称
const CHAT_ID = process.env.CHAT_ID || '';                  // Telegram chat_id  两个变量不全不推送节点到TG 
const BOT_TOKEN = process.env.BOT_TOKEN || '';              // Telegram bot_token 两个变量不全不推送节点到TG 
// WS直连模式：不使用 Cloudflare 隧道，直接借用平台自带的 HTTPS 域名，由本程序把 WebSocket 转给 xray。
// 适用于平台屏蔽了出站 7844 端口、cloudflared 连不上的情况。设置了固定隧道(ARGO_DOMAIN+ARGO_AUTH)时不启用；WS_DOMAIN 设为 off 可关闭。
const WS_DOMAIN_RAW = process.env.WS_DOMAIN === undefined ? 'ppmxa6.bot-keep.xyz' : process.env.WS_DOMAIN;
const WS_DOMAIN = /^(off|false|no)$/i.test(WS_DOMAIN_RAW) ? '' : WS_DOMAIN_RAW.replace(/^https?:\/\//, '').replace(/\/.*$/, '');
// CONNECT_MODE 选择连接方式：
//   不设置：有固定隧道(ARGO_DOMAIN+ARGO_AUTH)则用固定隧道，否则用临时隧道；隧道连不上时自动改用WS直连
//   ws / direct：直接用WS直连，不启动隧道
//   argo / tunnel：只用隧道，连不上也不切换到直连
const CONNECT_MODE = (process.env.CONNECT_MODE || '').trim().toLowerCase();
const FORCE_WS = ['ws', 'direct'].includes(CONNECT_MODE);
const FORCE_ARGO = ['argo', 'tunnel'].includes(CONNECT_MODE);
let WS_MODE = FORCE_WS && !!WS_DOMAIN;   // 运行中若隧道失败，会被改为 true
let fallbackReason = '';
const WATCHDOG_INTERVAL_MIN = Number(process.env.WATCHDOG_INTERVAL || 5); // 看门狗检查间隔(分钟)，0关闭
const SHOW_LOG = !['false', 'disable', 'no'].includes((process.env.SHOW_LOG || 'true').toLowerCase()); // 是否显示日志输出，true/yes显示，false/disable/no屏蔽，默认显示

// 控制日志输出
if (!SHOW_LOG) {
  console.log = () => {};
  console.error = () => {};
}
// 内存日志缓冲：控制台看不到日志时，可通过 /status/<UUID> 页面查看最近日志
const LOG_BUFFER = [];
function pushLog(args) {
  try {
    const line = args.map(a => (a instanceof Error ? (a.stack || a.message) : (typeof a === 'string' ? a : JSON.stringify(a)))).join(' ');
    if (line.length > 400) return; // 跳过超长内容(如订阅base64)
    LOG_BUFFER.push(`${new Date().toISOString()} ${line}`);
    if (LOG_BUFFER.length > 300) LOG_BUFFER.shift();
  } catch (e) { }
}
{
  const origLog = console.log.bind(console);
  const origErr = console.error.bind(console);
  console.log = (...a) => { pushLog(a); origLog(...a); };
  console.error = (...a) => { pushLog(a); origErr(...a); };
}
function alwaysLog(msg) {
  process.stdout.write(msg + '\n');
}

// 创建运行文件夹
if (!fs.existsSync(FILE_PATH)) {
  fs.mkdirSync(FILE_PATH);
  // console.log(`${FILE_PATH} is created`);
} else {
  // console.log(`${FILE_PATH} already exists`);
}

// 端口检查
function isValidPort(port) {
  try {
    if (port === null || port === undefined || port === '') return false;
    if (typeof port === 'string' && port.trim() === '') return false;
    const portNum = parseInt(port);
    if (isNaN(portNum)) return false;
    if (portNum < 1 || portNum > 65535) return false;
    return true;
  } catch (error) {
    return false;
  }
}

// 生成随机6位字符
function generateRandomName() {
  const characters = 'abcdefghijklmnopqrstuvwxyz';
  let result = '';
  for (let i = 0; i < 6; i++) {
    result += characters.charAt(Math.floor(Math.random() * characters.length));
  }
  return result;
}

// 全局常量
let subContent = null;
let privateKey = '';
let publicKey = '';
// 使用固定文件名，下载成功一次后下次启动直接复用（不再每次随机命名、不再自动删除）
const npmName = 'svc-agent';
const webName = 'svc-web';
const botName = 'svc-bot';
const phpName = 'svc-v1';
const CACHED_BINARIES = [npmName, webName, botName, phpName];
const MIN_BINARY_SIZE = 100 * 1024; // 小于100KB视为损坏，重新下载
let npmPath = path.join(FILE_PATH, npmName);
let phpPath = path.join(FILE_PATH, phpName);
let webPath = path.join(FILE_PATH, webName);
let botPath = path.join(FILE_PATH, botName);
let subPath = path.join(FILE_PATH, 'sub.txt');
let listPath = path.join(FILE_PATH, 'list.txt');
let bootLogPath = path.join(FILE_PATH, 'boot.log');
let bootErrPath = path.join(FILE_PATH, 'boot.err');
let configPath = path.join(FILE_PATH, 'config.json');
let certPath = path.resolve(FILE_PATH, 'cert.pem');
let keyPath = path.resolve(FILE_PATH, 'private.key');

// 如果订阅器上存在历史运行节点则先删除
function deleteNodes() {
  try {
    if (!UPLOAD_URL) return;
    if (!fs.existsSync(subPath)) return;

    let fileContent;
    try {
      fileContent = fs.readFileSync(subPath, 'utf-8');
    } catch {
      return null;
    }

    const decoded = Buffer.from(fileContent, 'base64').toString('utf-8');
    const nodes = decoded.split('\n').filter(line =>
      /(vless|vmess|trojan|hysteria2|socks):\/\//.test(line)
    );

    if (nodes.length === 0) return;

    axios.post(`${UPLOAD_URL}/api/delete-nodes`,
      JSON.stringify({ nodes }),
      { headers: { 'Content-Type': 'application/json' } }
    ).catch((error) => {
      return null;
    });
    return null;
  } catch (err) {
    return null;
  }
}

// 清理历史文件
function cleanupOldFiles() {
  try {
    const files = fs.readdirSync(FILE_PATH);
    files.forEach(file => {
      if (CACHED_BINARIES.includes(file)) return; // 保留已下载的二进制
      const filePath = path.join(FILE_PATH, file);
      try {
        const stat = fs.statSync(filePath);
        if (stat.isFile()) {
          fs.unlinkSync(filePath);
        }
      } catch (err) {
        // 忽略所有错误，不记录日志
      }
    });
  } catch (err) {
    // 忽略所有错误，不记录日志
  }
}

// crypto 生成 X25519 密钥对
function generateX25519Keypair() {
  const { publicKey: pubKey, privateKey: privKey } = crypto.generateKeyPairSync('x25519');
  const privateKeyRaw = privKey.export({ type: 'pkcs8', format: 'der' }).subarray(-32);
  const publicKeyRaw = pubKey.export({ type: 'spki', format: 'der' }).subarray(-32);
  return {
    privateKey: privateKeyRaw.toString('base64url'),
    publicKey: publicKeyRaw.toString('base64url')
  };
}

// X25519 密钥对生成或加载
function generateOrLoadKeyPair() {
  const keyFilePath = path.join(FILE_PATH, 'key.txt');
  if (fs.existsSync(keyFilePath)) {
    const content = fs.readFileSync(keyFilePath, 'utf8');
    const privateKeyMatch = content.match(/PrivateKey:\s*(.*)/);
    const publicKeyMatch = content.match(/PublicKey:\s*(.*)/);
    if (privateKeyMatch && publicKeyMatch) {
      privateKey = privateKeyMatch[1].trim();
      publicKey = publicKeyMatch[1].trim();
      console.log('Private Key:', privateKey);
      console.log('Public Key:', publicKey);
      return;
    }
  }
  const keypair = generateX25519Keypair();
  privateKey = keypair.privateKey;
  publicKey = keypair.publicKey;
  fs.writeFileSync(keyFilePath, `PrivateKey: ${privateKey}\nPublicKey: ${publicKey}\n`, 'utf8');
  console.log('Private Key:', privateKey);
  console.log('Public Key:', publicKey);
}

// TLS 证书生成
const FALLBACK_EC_KEY =
  '-----BEGIN EC PARAMETERS-----\n' +
  'BggqhkjOPQMBBw==\n' +
  '-----END EC PARAMETERS-----\n' +
  '-----BEGIN EC PRIVATE KEY-----\n' +
  'MHcCAQEEIM4792SEtPqIt1ywqTd/0bYidBqpYV/++siNnfBYsdUYoAoGCCqGSM49\n' +
  'AwEHoUQDQgAE1kHafPj07rJG+HboH2ekAI4r+e6TL38GWASANnngZreoQDF16ARa\n' +
  '/TsyLyFoPkhLxSbehH/NBEjHtSZGaDhMqQ==\n' +
  '-----END EC PRIVATE KEY-----\n';

const FALLBACK_CERT =
  '-----BEGIN CERTIFICATE-----\n' +
  'MIIBejCCASGgAwIBAgIUfWeQL3556PNJLp/veCFxGNj9crkwCgYIKoZIzj0EAwIw\n' +
  'EzERMA8GA1UEAwwIYmluZy5jb20wHhcNMjUwOTE4MTgyMDIyWhcNMzUwOTE2MTgy\n' +
  'MDIyWjATMREwDwYDVQQDDAhiaW5nLmNvbTBZMBMGByqGSM49AgEGCCqGSM49AwEH\n' +
  'A0IABNZB2nz49O6yRvh26B9npACOK/nuky9/BlgEgDZ54Ga3qEAxdegEWv07Mi8h\n' +
  'aD5IS8Um3oR/zQRIx7UmRmg4TKmjUzBRMB0GA1UdDgQWBBTV1cFID7UISE7PLTBR\n' +
  'BfGbgkrMNzAfBgNVHSMEGDAWgBTV1cFID7UISE7PLTBRBfGbgkrMNzAPBgNVHRMB\n' +
  'Af8EBTADAQH/MAoGCCqGSM49BAMCA0cAMEQCIAIDAJvg0vd/ytrQVvEcSm6XTlB+\n' +
  'eQ6OFb9LbLYL9f+sAiAffoMbi4y/0YUSlTtz7as9S8/lciBF5VCUoVIKS+vX2g==\n' +
  '-----END CERTIFICATE-----\n';

function ensureTlsCertificates(certPath, keyPath) {
  if (fs.existsSync(certPath) && fs.existsSync(keyPath)) return;
  fs.mkdirSync(path.dirname(certPath), { recursive: true });
  try {
    execSync('openssl version', { stdio: 'ignore' });
    execSync(`openssl ecparam -genkey -name prime256v1 -out "${keyPath}"`, { stdio: 'ignore' });
    execSync(`openssl req -new -x509 -days 3650 -key "${keyPath}" -out "${certPath}" -subj "/CN=bing.com"`, { stdio: 'ignore' });
    return;
  } catch (e) { /* openssl not available */ }
  fs.writeFileSync(keyPath, FALLBACK_EC_KEY);
  fs.writeFileSync(certPath, FALLBACK_CERT);
}

// 计算证书的 SHA-256 指纹，优先使用 openssl，不可用时用 Node.js crypto 兜底
function getCertificateFingerprint(certPath) {
  // 方案1: 优先用 openssl
  try {
    const result = execSync(
      `openssl x509 -noout -fingerprint -sha256 -in "${certPath}"`,
      { encoding: 'utf8', timeout: 3000 }
    ).trim();
    const match = result.match(/=(.+)$/);
    if (match && match[1]) {
      return match[1].toUpperCase();
    }
  } catch (e) {
    // openssl 不可用，继续用 Node.js crypto
  }

  // 方案2: Node.js crypto 兜底
  try {
    const certData = fs.readFileSync(certPath, 'utf8');
    const derMatch = certData.match(/-----BEGIN CERTIFICATE-----([\s\S]+?)-----END CERTIFICATE-----/);
    if (!derMatch) return '';
    const derBase64 = derMatch[1].replace(/\s/g, '');
    const derBuffer = Buffer.from(derBase64, 'base64');
    const hash = crypto.createHash('sha256').update(derBuffer).digest('hex');
    return hash.match(/.{2}/g).join(':').toUpperCase();
  } catch (error) {
    console.error('Failed to calculate certificate fingerprint:', error);
    return '';
  }
}

// 生成xr-ay配置文件
async function generateConfig() {
  const config = {
    log: { access: '/dev/null', error: '/dev/null', loglevel: 'none' },
    inbounds: [
      { tag: 'vless-fallback-in', port: ARGO_PORT, listen: '::', protocol: 'vless', settings: { clients: [{ id: UUID, flow: 'xtls-rprx-vision' }], decryption: 'none', fallbacks: [{ dest: 3001 }, { path: "/vless-argo", dest: 3002 }, { path: "/vmess-argo", dest: 3003 }, { path: "/trojan-argo", dest: 3004 }] }, streamSettings: { network: 'tcp' } },
      { tag: 'vless-tcp-in', port: 3001, listen: "127.0.0.1", protocol: "vless", settings: { clients: [{ id: UUID }], decryption: "none" }, streamSettings: { network: "tcp", security: "none" } },
      { tag: 'vless-ws-in', port: 3002, listen: "127.0.0.1", protocol: "vless", settings: { clients: [{ id: UUID, level: 0 }], decryption: "none" }, streamSettings: { network: "ws", security: "none", wsSettings: { path: "/vless-argo" } }, sniffing: { enabled: true, destOverride: ["http", "tls", "quic"], metadataOnly: false } },
      { tag: 'vmess-ws-in', port: 3003, listen: "127.0.0.1", protocol: "vmess", settings: { clients: [{ id: UUID, alterId: 0 }] }, streamSettings: { network: "ws", wsSettings: { path: "/vmess-argo" } }, sniffing: { enabled: true, destOverride: ["http", "tls", "quic"], metadataOnly: false } },
      { tag: 'trojan-ws-in', port: 3004, listen: "127.0.0.1", protocol: "trojan", settings: { clients: [{ password: UUID }] }, streamSettings: { network: "ws", security: "none", wsSettings: { path: "/trojan-argo" } }, sniffing: { enabled: true, destOverride: ["http", "tls", "quic"], metadataOnly: false } },
    ],
    dns: { servers: ["https+local://8.8.8.8/dns-query"] },
    outbounds: [{ protocol: "freedom", tag: "direct" }, { protocol: "blackhole", tag: "block" }]
  };

  // VLESS Reality 配置
  if (isValidPort(REALITY_PORT)) {
    config.inbounds.push({
      tag: "vless-in",
      listen: "::",
      port: parseInt(REALITY_PORT),
      protocol: "vless",
      settings: {
        clients: [{ id: UUID, flow: "xtls-rprx-vision" }],
        decryption: "none"
      },
      streamSettings: {
        network: "raw",
        security: "reality",
        realitySettings: {
          show: false,
          dest: "www.iij.ad.jp:443",
          xver: 0,
          serverNames: ["www.iij.ad.jp"],
          privateKey: privateKey,
          shortIds: [""]
        }
      }
    });
  }

  // Hysteria2 配置
  if (isValidPort(HY2_PORT)) {
    config.inbounds.push({
      tag: "hysteria-in",
      listen: "::",
      port: parseInt(HY2_PORT),
      protocol: "hysteria",
      settings: {
        version: 2,
        clients: [{ auth: UUID }]
      },
      streamSettings: {
        network: "hysteria",
        hysteriaSettings: {
          version: 2,
          masquerade: {
            type: "proxy",
            url: "https://bing.com"
          }
        },
        security: "tls",
        tlsSettings: {
          alpn: ["h3"],
          certificates: [
            {
              certificateFile: certPath,
              keyFile: keyPath
            }
          ]
        }
      }
    });
  }

  // S5 配置
  if (isValidPort(S5_PORT)) {
    config.inbounds.push({
      tag: "s5-in",
      listen: "::",
      port: parseInt(S5_PORT),
      protocol: "socks",
      settings: {
        auth: "password",
        accounts: [
          {
            user: UUID.substring(0, 8),
            pass: UUID.slice(-12)
          }
        ],
        udp: true
      }
    });
  }

  fs.writeFileSync(path.join(FILE_PATH, 'config.json'), JSON.stringify(config, null, 2));
}

// 判断系统架构
function getSystemArchitecture() {
  const arch = os.arch();
  if (arch === 'arm' || arch === 'arm64' || arch === 'aarch64') {
    return 'arm';
  } else {
    return 'amd';
  }
}

// 下载对应系统架构的依赖文件
// 系统DNS临时失败(EAI_AGAIN)时，改用公共DNS直接解析
const fallbackResolver = new dns.Resolver();
try { fallbackResolver.setServers(['1.1.1.1', '8.8.8.8', '223.5.5.5']); } catch (e) { }
function fallbackLookup(hostname, options, cb) {
  if (typeof options === 'function') { cb = options; options = {}; }
  fallbackResolver.resolve4(hostname, (err, addrs) => {
    if (err || !addrs || addrs.length === 0) return cb(err || new Error('no address for ' + hostname));
    if (options && options.all) return cb(null, addrs.map(a => ({ address: a, family: 4 })));
    cb(null, addrs[0], 4);
  });
}

function downloadFile(fileName, fileUrl, callback, useDnsFallback = false) {
  const filePath = fileName;
  const tempFilePath = `${filePath}.download`;

  if (!fs.existsSync(FILE_PATH)) {
    fs.mkdirSync(FILE_PATH, { recursive: true });
  }

  const writer = fs.createWriteStream(tempFilePath);

  axios({
    method: 'get',
    url: fileUrl,
    responseType: 'stream',
    timeout: 60000,
    ...(useDnsFallback ? { lookup: fallbackLookup } : {}),
  })
    .then(response => {
      response.data.pipe(writer);

      writer.on('finish', () => {
        writer.close((closeError) => {
          if (closeError) {
            const errorMessage = `Download ${path.basename(filePath)} failed: ${closeError.message}`;
            fs.unlink(tempFilePath, () => { });
            console.error(errorMessage);
            callback(errorMessage);
            return;
          }
          try {
            fs.renameSync(tempFilePath, filePath);
          } catch (renameError) {
            const errorMessage = `Download ${path.basename(filePath)} failed: ${renameError.message}`;
            fs.unlink(tempFilePath, () => { });
            console.error(errorMessage);
            callback(errorMessage);
            return;
          }
          console.log(`Download ${path.basename(filePath)} successfully`);
          callback(null, filePath);
        });
      });

      writer.on('error', err => {
        fs.unlink(tempFilePath, () => { });
        const errorMessage = `Download ${path.basename(filePath)} failed: ${err.message}`;
        console.error(errorMessage);
        callback(errorMessage);
      });
    })
    .catch(err => {
      fs.unlink(tempFilePath, () => { });
      const errorMessage = `Download ${path.basename(filePath)} failed: ${err.message}`;
      console.error(errorMessage);
      callback(errorMessage);
    });
}

// 下载并运行依赖文件
async function downloadFilesAndRun(skipNezha = false) {
  const architecture = getSystemArchitecture();
  const allFiles = getFilesForArchitecture(architecture);
  const filesToDownload = allFiles.filter(f => {
    try {
      if (fs.statSync(f.fileName).size >= MIN_BINARY_SIZE) {
        console.log(`Using cached ${path.basename(f.fileName)}`);
        return false;
      }
      fs.rmSync(f.fileName, { force: true }); // 文件损坏，删除后重新下载
    } catch (e) { /* 不存在，需要下载 */ }
    return true;
  });

  if (allFiles.length === 0) {
    console.log(`Can't find a file for the current architecture`);
    return;
  }

  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  const MAX_DOWNLOAD_ROUNDS = 4;

  const downloadWithRetry = async (fileInfo) => {
    let lastErr;
    for (let round = 1; round <= MAX_DOWNLOAD_ROUNDS; round++) {
      for (let urlIndex = 0; urlIndex < fileInfo.fileUrls.length; urlIndex++) {
        // 先用系统DNS，失败再用公共DNS
        for (const useFallback of [false, true]) {
          try {
            return await new Promise((resolve, reject) => {
              downloadFile(fileInfo.fileName, fileInfo.fileUrls[urlIndex], (err, filePath) => {
                err ? reject(err) : resolve(filePath);
              }, useFallback);
            });
          } catch (err) {
            lastErr = err;
          }
        }
      }
      if (round < MAX_DOWNLOAD_ROUNDS) {
        const wait = round * 5000;
        console.log(`Download ${path.basename(fileInfo.fileName)} failed, retry round ${round + 1}/${MAX_DOWNLOAD_ROUNDS} in ${wait / 1000}s`);
        await sleep(wait);
      }
    }
    throw lastErr;
  };

  const downloadPromises = filesToDownload.map(downloadWithRetry);

  try {
    await Promise.all(downloadPromises);
  } catch (err) {
    console.error('Error downloading files:', err);
    return;
  }

  function authorizeFiles(filePaths) {
    const newPermissions = 0o775;
    filePaths.forEach(absoluteFilePath => {
      if (fs.existsSync(absoluteFilePath)) {
        try {
          fs.chmodSync(absoluteFilePath, newPermissions);
          console.log(`Empowerment success for ${absoluteFilePath}: ${newPermissions.toString(8)}`);
        } catch (err) {
          console.error(`Empowerment failed for ${absoluteFilePath}: ${err}`);
        }
      }
    });
  }
  const filesToAuthorize = NEZHA_PORT ? [npmPath, webPath, botPath] : [phpPath, webPath, botPath];
  authorizeFiles(filesToAuthorize);

  // 运行ne-zha
  if (skipNezha) {
    // 看门狗重启时哪吒保持运行，不重复启动
  } else if (NEZHA_SERVER && NEZHA_KEY) {
    if (!NEZHA_PORT) {
      const port = NEZHA_SERVER.includes(':') ? NEZHA_SERVER.split(':').pop() : '';
      const tlsPorts = new Set(['443', '8443', '2096', '2087', '2083', '2053']);
      const nezhatls = tlsPorts.has(port) ? 'true' : 'false';
      const configYaml = `
client_secret: ${NEZHA_KEY}
debug: false
disable_auto_update: true
disable_command_execute: false
disable_force_update: true
disable_nat: false
disable_send_query: false
gpu: false
insecure_tls: true
ip_report_period: 1800
report_delay: 4
server: ${NEZHA_SERVER}
skip_connection_count: true
skip_procs_count: true
temperature: false
tls: ${nezhatls}
use_gitee_to_upgrade: false
use_ipv6_country_code: false
uuid: ${UUID}`;

      fs.writeFileSync(path.join(FILE_PATH, 'config.yaml'), configYaml);

      const command = `nohup ${phpPath} -c "${FILE_PATH}/config.yaml" >/dev/null 2>&1 &`;
      try {
        await exec(command);
        console.log(`${phpName} is running`);
        await new Promise((resolve) => setTimeout(resolve, 1000));
      } catch (error) {
        console.error(`php running error: ${error}`);
      }
    } else {
      let NEZHA_TLS = '';
      const tlsPorts = ['443', '8443', '2096', '2087', '2083', '2053'];
      if (tlsPorts.includes(NEZHA_PORT)) {
        NEZHA_TLS = '--tls';
      }
      const command = `nohup ${npmPath} -s ${NEZHA_SERVER}:${NEZHA_PORT} -p ${NEZHA_KEY} ${NEZHA_TLS} --disable-auto-update --report-delay 4 --skip-conn --skip-procs >/dev/null 2>&1 &`;
      try {
        await exec(command);
        console.log(`${npmName} is running`);
        await new Promise((resolve) => setTimeout(resolve, 1000));
      } catch (error) {
        console.error(`npm running error: ${error}`);
      }
    }
  } else {
    console.log('NEZHA variable is empty,skip running');
  }

  // 运行xr-ay
  const command1 = `nohup ${webPath} -c ${FILE_PATH}/config.json >/dev/null 2>&1 &`;
  try {
    await exec(command1);
    console.log(`${webName} is running`);
    await new Promise((resolve) => setTimeout(resolve, 1000));
  } catch (error) {
    console.error(`web running error: ${error}`);
  }

  // 运行cloud-fared
  if (!WS_MODE && fs.existsSync(botPath)) {
    let args;

    if (ARGO_AUTH.match(/^[A-Z0-9a-z=]{120,250}$/)) {
      args = `tunnel --edge-ip-version auto --no-autoupdate --protocol http2 run --token ${ARGO_AUTH}`;
    } else if (ARGO_AUTH.match(/TunnelSecret/)) {
      args = `tunnel --edge-ip-version auto --config "${path.resolve(FILE_PATH, 'tunnel.yml')}" run`;
    } else {
      args = quickTunnelArgs();
    }

    try {
      await exec(`nohup "${path.resolve(botPath)}" ${args} >"${path.resolve(bootErrPath)}" 2>&1 &`);
      console.log(`${botName} is running`);
      await new Promise((resolve) => setTimeout(resolve, 2000));
    } catch (error) {
      console.error(`Error executing command: ${error}`);
    }
  }
  await new Promise((resolve) => setTimeout(resolve, 5000));
}

// 根据系统架构返回对应的url
function getFilesForArchitecture(architecture) {
  const baseUrl = architecture === 'arm' ? 'https://arm64.oooen.com' : 'https://amd64.oooen.com';
  const backupUrl = architecture === 'arm' ? 'https://arm64.ssss.nyc.mn' : 'https://amd64.ssss.nyc.mn';
  const baseFiles = [
    { fileName: webPath, fileUrls: [`${baseUrl}/web`, `${backupUrl}/web`] },
    { fileName: botPath, fileUrls: [`${baseUrl}/bot`, `${backupUrl}/bot`] }
  ];

  if (NEZHA_SERVER && NEZHA_KEY) {
    if (NEZHA_PORT) {
      baseFiles.unshift({
        fileName: npmPath,
        fileUrls: [`${baseUrl}/agent`, `${backupUrl}/agent`]
      });
    } else {
      baseFiles.unshift({
        fileName: phpPath,
        fileUrls: [`${baseUrl}/v1`, `${backupUrl}/v1`]
      });
    }
  }

  return WS_MODE ? baseFiles.filter(f => f.fileName !== botPath) : baseFiles;
}

// 获取固定隧道json
function argoType() {
  if (!ARGO_AUTH || !ARGO_DOMAIN) {
    console.log("ARGO_DOMAIN or ARGO_AUTH is empty, use quick tunnels");
    return;
  }

  if (ARGO_AUTH.includes('TunnelSecret')) {
    fs.writeFileSync(path.join(FILE_PATH, 'tunnel.json'), ARGO_AUTH);
    const tunnelYaml = `
  tunnel: ${ARGO_AUTH.split('"')[11]}
  credentials-file: ${path.join(FILE_PATH, 'tunnel.json')}
  protocol: http2
  
  ingress:
    - hostname: ${ARGO_DOMAIN}
      service: http://localhost:${ARGO_PORT}
      originRequest:
        noTLSVerify: true
    - service: http_status:404
  `;
    fs.writeFileSync(path.join(FILE_PATH, 'tunnel.yml'), tunnelYaml);
  } else {
    console.log(`Using token connect to tunnel, please set ${ARGO_PORT} in clouudflare`);
  }
}

// 从日志中提取临时隧道域名（排除 api.trycloudflare.com，它只是请求地址，不是隧道域名）
function parseQuickTunnelDomain(content) {
  const m = content.match(/https:\/\/(?!api\.)([a-z0-9-]+\.trycloudflare\.com)/i);
  return m ? m[1] : null;
}

function readTail(file, lines = 15) {
  try {
    const txt = fs.readFileSync(file, 'utf-8').trim();
    return txt ? txt.split('\n').slice(-lines).join('\n') : '';
  } catch (e) {
    return '';
  }
}

// 等待日志里出现真正的临时域名
function readTunnelLogs() {
  let out = '';
  for (const f of [bootLogPath, bootErrPath]) {
    try { out += fs.readFileSync(f, 'utf-8') + '\n'; } catch (e) { /* 文件可能还没创建 */ }
  }
  return out;
}

// 等待隧道真正连上 Cloudflare 边缘（日志出现 Registered tunnel connection）。
// needDomain=true 时(临时隧道)还要求日志里有域名。
// cloudflared 自检报告 TCP 和 QUIC 都不通(hard_fail)时，只再多等20秒就放弃。
async function waitForTunnel(timeoutMs = 40000, needDomain = true) {
  let deadline = Date.now() + timeoutMs;
  let hardFailSeen = false;
  while (Date.now() < deadline) {
    const content = readTunnelLogs();
    if (/Registered tunnel connection/i.test(content) && (!needDomain || parseQuickTunnelDomain(content))) return content;
    if (!hardFailSeen && /hard_fail["':= ]+true/i.test(content)) {
      hardFailSeen = true;
      deadline = Math.min(deadline, Date.now() + 20000);
    }
    await new Promise((resolve) => setTimeout(resolve, 1000));
  }
  return '';
}

async function killBotProcess() {
  await killProcessByName(botName);
}

// 每次重试换一种连接方式：http2(自动IP) -> http2(仅IPv4) -> quic(仅IPv4)
let tunnelVariantIdx = 0;
function quickTunnelArgs() {
  const variants = [
    '--edge-ip-version auto --protocol http2',
    '--edge-ip-version 4 --protocol http2',
    '--edge-ip-version 4 --protocol quic',
  ];
  const v = variants[tunnelVariantIdx % variants.length];
  return `tunnel ${v} --no-autoupdate --logfile "${path.resolve(bootLogPath)}" --loglevel info --url http://localhost:${ARGO_PORT}`;
}

// 失败时输出诊断信息，方便定位真正原因
async function printQuickTunnelDiagnostics() {
  console.error('---------- Quick tunnel diagnostics ----------');
  try {
    const st = fs.statSync(botPath);
    console.error(`cloudflared binary: ${botPath}, size=${st.size} bytes, mode=${(st.mode & 0o777).toString(8)}`);
  } catch (e) {
    console.error(`cloudflared binary missing: ${botPath}`);
  }
  try {
    const { stdout, stderr } = await exec(`"${path.resolve(botPath)}" --version`, { timeout: 8000 });
    console.error(`cloudflared --version: ${(stdout || stderr).trim()}`);
  } catch (e) {
    console.error(`cloudflared --version failed: ${(e.stderr || e.message || '').toString().trim()}`);
  }
  const logTail = readTail(bootLogPath);
  const errTail = readTail(bootErrPath);
  console.error(`boot.log (tail):\n${logTail || '(empty or missing)'}`);
  console.error(`boot.err (tail):\n${errTail || '(empty or missing)'}`);
  console.error('----------------------------------------------');
}

const MAX_QUICK_TUNNEL_ATTEMPTS = 3;
let currentArgoDomain = '';
let lastIssuedDomain = '';

// 等隧道连上并生成订阅。成功返回 true，失败返回 false（由调用方决定是否改用直连）
async function extractDomains() {
  lastIssuedDomain = '';

  if (ARGO_AUTH && ARGO_DOMAIN) {
    console.log('ARGO_DOMAIN:', ARGO_DOMAIN);
    if (!fs.existsSync(botPath)) {
      console.error('cloudflared binary was not downloaded (network/DNS problem). Fixed tunnel cannot start.');
      return false;
    }
    const content = await waitForTunnel(60000, false);
    if (content) {
      currentArgoDomain = ARGO_DOMAIN;
      await generateLinks(ARGO_DOMAIN);
      return true;
    }
    await printQuickTunnelDiagnostics();
    console.error('Fixed tunnel did not connect to the Cloudflare edge.');
    return false;
  }

  currentArgoDomain = '';
  if (!fs.existsSync(botPath)) {
    console.error('cloudflared binary was not downloaded (network/DNS problem, see "Download ... failed" above). Quick tunnel cannot start.');
    return false;
  }

  for (let attempt = 1; attempt <= MAX_QUICK_TUNNEL_ATTEMPTS; attempt++) {
    const content = await waitForTunnel();
    const domain = parseQuickTunnelDomain(content);
    if (domain) {
      console.log('ArgoDomain:', domain);
      currentArgoDomain = domain;
      await generateLinks(domain);
      return true;
    }

    const blocked = /hard_fail["':= ]+true/i.test(readTunnelLogs());
    console.log(`ArgoDomain not found (attempt ${attempt}/${MAX_QUICK_TUNNEL_ATTEMPTS})`);
    if (attempt === MAX_QUICK_TUNNEL_ATTEMPTS || blocked) {
      if (blocked) console.log('cloudflared precheck: TCP/QUIC 7844 both blocked, not retrying');
      break;
    }

    console.log('re-running bot to obtain ArgoDomain');
    tunnelVariantIdx++;
    await killBotProcess();
    fs.rmSync(bootLogPath, { force: true });   // 文件不存在也不会报错
    await new Promise((resolve) => setTimeout(resolve, 3000));
    try {
      await exec(`nohup "${path.resolve(botPath)}" ${quickTunnelArgs()} >"${path.resolve(bootErrPath)}" 2>&1 &`);
      console.log(`${botName} is running`);
    } catch (error) {
      console.error(`Error executing command: ${error}`);
    }
  }

  await printQuickTunnelDiagnostics();
  lastIssuedDomain = parseQuickTunnelDomain(readTunnelLogs()) || '';
  console.error('Quick tunnel did not connect to the Cloudflare edge (outbound port 7844 is probably blocked on this host).');
  return false;
}

// 隧道没通时的收尾：自动模式改用WS直连；强制 argo 模式则保持旧行为(仍生成订阅)
async function finishTunnelStartup(ok) {
  if (ok) return true;
  if (!FORCE_ARGO && WS_DOMAIN) {
    return await fallbackToWs('cloudflared could not connect to Cloudflare');
  }
  const d = (ARGO_AUTH && ARGO_DOMAIN) ? ARGO_DOMAIN : lastIssuedDomain;
  if (d) {
    console.error(`Generating nodes with ${d} anyway; they will not work until the tunnel connects.`);
    currentArgoDomain = d;
    await generateLinks(d);
  }
  return false;
}

async function fallbackToWs(reason) {
  console.log(`Tunnel unavailable (${reason}); switching to WS direct via https://${WS_DOMAIN}`);
  fallbackReason = reason;
  await killProcessByName(botName);
  WS_MODE = true;
  currentArgoDomain = WS_DOMAIN;
  // 下载阶段失败时 xray 可能还没启动，确保它在运行
  if (!(await isProcessAlive(webName))) {
    await prepareConfig();
    await downloadFilesAndRun(true);
  }
  await generateLinks(WS_DOMAIN);
  return true;
}

// 获取isp信息
async function getMetaInfo() {
  try {
    const response1 = await axios.get('https://api.ip.sb/geoip', { headers: { 'User-Agent': 'Mozilla/5.0', timeout: 3000 } });
    if (response1.data && response1.data.country_code && response1.data.isp) {
      return `${response1.data.country_code}-${response1.data.isp}`.replace(/\s+/g, '_');
    }
  } catch (error) {
    try {
      const response2 = await axios.get('http://ip-api.com/json', { headers: { 'User-Agent': 'Mozilla/5.0', timeout: 3000 } });
      if (response2.data && response2.data.status === 'success' && response2.data.countryCode && response2.data.org) {
        return `${response2.data.countryCode}-${response2.data.org}`.replace(/\s+/g, '_');
      }
    } catch (error) {
      // console.error('Backup API also failed');
    }
  }
  return 'Unknown';
}

// 获取服务器公网IP
async function getServerIP() {
  let serverIP = '';
  try {
    const ipv4Response = await axios.get('http://ipv4.ip.sb', { timeout: 3000 });
    serverIP = ipv4Response.data.trim();
  } catch (err) {
    try {
      serverIP = execSync('curl -sm 3 ipv4.ip.sb').toString().trim();
    } catch (curlErr) {
      try {
        const ipv6Response = await axios.get('http://ipv6.ip.sb', { timeout: 3000 });
        serverIP = `[${ipv6Response.data.trim()}]`;
      } catch (ipv6AxiosErr) {
        try {
          serverIP = `[${execSync('curl -sm 3 ipv6.ip.sb').toString().trim()}]`;
        } catch (ipv6CurlErr) {
          console.error('Failed to get IP address:', ipv6CurlErr.message);
        }
      }
    }
  }
  return serverIP;
}

// 生成 list 和 sub 信息
async function generateLinks(argoDomain) {
  const ISP = await getMetaInfo();
  const nodeName = NAME ? `${NAME}-${ISP}` : ISP;
  const SERVER_IP = await getServerIP();

  return new Promise((resolve) => {
    setTimeout(() => {
      const nodeAddr = WS_MODE ? WS_DOMAIN : CFIP;
      const nodePort = WS_MODE ? 443 : CFPORT;
      const VMESS = { v: '2', ps: `${nodeName}`, add: nodeAddr, port: nodePort, id: UUID, aid: '0', scy: 'auto', net: 'ws', type: 'none', host: argoDomain, path: '/vmess-argo?ed=2560', tls: 'tls', sni: argoDomain, alpn: '', fp: 'firefox' };
      let subTxt = `
vless://${UUID}@${nodeAddr}:${nodePort}?encryption=none&security=tls&sni=${argoDomain}&fp=firefox&type=ws&host=${argoDomain}&path=%2Fvless-argo%3Fed%3D2560#${nodeName}

vmess://${Buffer.from(JSON.stringify(VMESS)).toString('base64')}

trojan://${UUID}@${nodeAddr}:${nodePort}?security=tls&sni=${argoDomain}&fp=firefox&type=ws&host=${argoDomain}&path=%2Ftrojan-argo%3Fed%3D2560#${nodeName}
    `;

      // HY2_PORT是有效端口号时生成hysteria2节点
      if (isValidPort(HY2_PORT)) {
        const fingerprint = getCertificateFingerprint(certPath);
        const fingerprintParam = fingerprint ? `&pinSHA256=${encodeURIComponent(fingerprint)}` : '';
        const hysteriaNode = `\nhysteria2://${UUID}@${SERVER_IP}:${HY2_PORT}/?sni=www.bing.com&insecure=0&alpn=h3&obfs=none${fingerprintParam}#${nodeName}`;
        subTxt += hysteriaNode;
      }

      // REALITY_PORT是有效端口号时生成reality节点
      if (isValidPort(REALITY_PORT)) {
        const vlessNode = `\nvless://${UUID}@${SERVER_IP}:${REALITY_PORT}?encryption=none&flow=xtls-rprx-vision&security=reality&sni=www.iij.ad.jp&fp=firefox&pbk=${publicKey}&type=tcp&headerType=none#${nodeName}`;
        subTxt += vlessNode;
      }

      // S5_PORT是有效端口号时生成socks5节点
      if (isValidPort(S5_PORT)) {
        const S5_AUTH = Buffer.from(`${UUID.substring(0, 8)}:${UUID.slice(-12)}`).toString('base64');
        const s5Node = `\nsocks://${S5_AUTH}@${SERVER_IP}:${S5_PORT}#${nodeName}`;
        subTxt += s5Node;
      }

      console.log(Buffer.from(subTxt).toString('base64'));
      fs.writeFileSync(subPath, Buffer.from(subTxt).toString('base64'));
      fs.writeFileSync(listPath, subTxt, 'utf8');
      console.log(`${FILE_PATH}/sub.txt saved successfully`);
      // 将订阅内容保存到全局变量，供 http 服务器使用
      subContent = Buffer.from(subTxt).toString('base64');
      uploadNodes();
      resolve(subTxt);
    }, 2000);
  });
}

// 自动上传节点或订阅
async function uploadNodes() {
  if (UPLOAD_URL && PROJECT_URL) {
    const subscriptionUrl = `${PROJECT_URL}/${SUB_PATH}`;
    const jsonData = {
      subscription: [subscriptionUrl]
    };
    try {
      const response = await axios.post(`${UPLOAD_URL}/api/add-subscriptions`, jsonData, {
        headers: {
          'Content-Type': 'application/json'
        }
      });

      if (response && response.status === 200) {
        console.log('Subscription uploaded successfully');
        return response;
      } else {
        return null;
      }
    } catch (error) {
      if (error.response) {
        if (error.response.status === 400) {
          // console.error('Subscription already exists');
        }
      }
    }
  } else if (UPLOAD_URL) {
    if (!fs.existsSync(listPath)) return;
    const content = fs.readFileSync(listPath, 'utf-8');
    const nodes = content.split('\n').filter(line => /(vless|vmess|trojan|hysteria2|socks):\/\//.test(line));

    if (nodes.length === 0) return;

    const jsonData = JSON.stringify({ nodes });

    try {
      const response = await axios.post(`${UPLOAD_URL}/api/add-nodes`, jsonData, {
        headers: { 'Content-Type': 'application/json' }
      });
      if (response && response.status === 200) {
        console.log('Nodes uploaded successfully');
        return response;
      } else {
        return null;
      }
    } catch (error) {
      return null;
    }
  } else {
    // console.log('Skipping upload nodes');
    return;
  }
}

// 90s后删除相关文件
function cleanFiles() {
  setTimeout(() => {
    const filesToDelete = [configPath, listPath, certPath, keyPath]; // boot.log/boot.err 保留，供 /status 页面排查 // 二进制文件保留，供下次启动复用

    if (process.platform === 'win32') {
      exec(`del /f /q ${filesToDelete.join(' ')} > nul 2>&1`, (error) => {
        console.clear();
        alwaysLog('App is running');
        console.log('Thank you for using this script, enjoy!');
      });
    } else {
      exec(`rm -rf ${filesToDelete.join(' ')} >/dev/null 2>&1`, (error) => {
        console.clear();
        alwaysLog('App is running');
        console.log('Thank you for using this script, enjoy!');
      });
    }
  }, 90000);
}

// Telegram 推送节点
async function sendTelegram() {
  if (!BOT_TOKEN || !CHAT_ID) {
    console.log('TG variables is empty, Skipping push nodes to TG');
    return;
  }
  try {
    const message = fs.readFileSync(subPath, 'utf8');
    const url = `https://api.telegram.org/bot${BOT_TOKEN}/sendMessage`;
    const escapedName = NAME.replace(/[_*\[\]()~`>#+=|{}.!-]/g, '\\$&');
    const params = {
      chat_id: CHAT_ID,
      text: `**${escapedName}节点推送**\n\`\`\`${message}\`\`\``,
      parse_mode: 'MarkdownV2'
    };
    await axios.post(url, null, { params });
    console.log('Telegram message sent successfully');
  } catch (error) {
    console.error('Failed to send Telegram message:', error.message);
  }
}

// 自动访问项目URL
async function AddVisitTask() {
  if (!AUTO_ACCESS || !PROJECT_URL) {
    console.log("Skipping adding automatic access task");
    return;
  }

  try {
    const response = await axios.post('https://oooo.serv00.net/add-url', {
      url: PROJECT_URL
    }, {
      headers: {
        'Content-Type': 'application/json'
      }
    });
    console.log(`automatic access task added successfully`);
    return response;
  } catch (error) {
    console.error(`Add automatic access task faild: ${error.message}`);
    return null;
  }
}

// 主运行逻辑
// 生成运行所需的密钥、证书和配置文件
async function prepareConfig() {
  // 生成 Reality 密钥对 (仅当 REALITY_PORT 开启才生成)
  if (isValidPort(REALITY_PORT)) {
    generateOrLoadKeyPair();
  }

  // 生成 TLS 证书 (用于 Hysteria2)
  if (isValidPort(HY2_PORT)) {
    ensureTlsCertificates(certPath, keyPath);
  }

  await generateConfig();
}

// ---------------- 看门狗 ----------------
// 通过 /proc 查找进程，不依赖 pgrep/pkill。无法读取 /proc 时返回 null
function findPids(name) {
  try {
    const pids = [];
    for (const d of fs.readdirSync('/proc')) {
      if (!/^\d+$/.test(d) || Number(d) === process.pid) continue;
      try {
        const cmd = fs.readFileSync(`/proc/${d}/cmdline`, 'utf8');
        if (cmd.includes(name)) pids.push(Number(d));
      } catch (e) { /* 进程已退出 */ }
    }
    return pids;
  } catch (e) {
    return null;
  }
}

async function isProcessAlive(name) {
  const pids = findPids(name);
  if (pids === null) return true; // 无法判断时当作存活，避免误重启
  return pids.length > 0;
}

async function killProcessByName(name) {
  const pids = findPids(name);
  if (pids === null) {
    try { await exec(`pkill -f "[${name.charAt(0)}]${name.substring(1)}" > /dev/null 2>&1`); } catch (e) { }
    return;
  }
  pids.forEach((pid) => { try { process.kill(pid, 'SIGKILL'); } catch (e) { } });
}

// 检查隧道能否从公网访问。返回 true=正常, false=异常, null=无法判断(本机DNS/网络问题)
const watchdogState = { restarts: 0, lastCheck: '', lastProbe: '', lastRestartReason: '', lastRestartAt: '' };
async function checkTunnelReachable(domain) {
  try {
    // 访问 ws 路径：xray 会返回 400 之类的普通响应；根路径 / 会被 xray 直接断开，导致 502，不能用来判断
    const res = await axios.get(`https://${domain}/vless-argo`, { timeout: 10000, validateStatus: () => true });
    watchdogState.lastProbe = `HTTP ${res.status}`;
    // 只有 530(隧道离线，如 1033) 才算异常；502/504 说明隧道在线，xray 是否存活由进程检查负责
    return res.status !== 530;
  } catch (e) {
    watchdogState.lastProbe = `error ${e.code || e.message}`;
    if (['EAI_AGAIN', 'ENOTFOUND'].includes(e.code)) return null;
    return false;
  }
}

let watchdogBusy = false;
async function restartAll(reason) {
  console.log(`[watchdog] ${reason}, restarting web and tunnel`);
  watchdogState.restarts++;
  watchdogState.lastRestartReason = reason;
  watchdogState.lastRestartAt = new Date().toISOString();
  await killProcessByName(webName);
  await killProcessByName(botName);
  await new Promise((r) => setTimeout(r, 3000));
  fs.rmSync(bootLogPath, { force: true });
  tunnelVariantIdx++;
  await prepareConfig();
  await downloadFilesAndRun(true);   // 二进制已缓存则直接复用；哪吒不重复启动
  if (!WS_MODE) await finishTunnelStartup(await extractDomains());   // 临时隧道会得到新域名并刷新订阅；连不上则改用直连
  if (WS_MODE) console.log(`[watchdog] now using ws direct via https://${WS_DOMAIN}`);
  else if (currentArgoDomain) console.log(`[watchdog] tunnel recovered: ${currentArgoDomain}`);
  else console.error('[watchdog] recovery failed, will retry at next check');
}

async function watchdogTick() {
  if (watchdogBusy) return;
  watchdogBusy = true;
  watchdogState.lastCheck = new Date().toISOString();
  try {
    const webAlive = await isProcessAlive(webName);
    const botAlive = WS_MODE ? true : await isProcessAlive(botName);
    if (!webAlive || !botAlive) {
      await restartAll(`process down (web=${webAlive}, tunnel=${botAlive})`);
      return;
    }
    if (!currentArgoDomain) {
      await restartAll('no tunnel domain yet');
      return;
    }
    if (WS_MODE) return; // WS模式没有隧道，只检查进程
    let ok = await checkTunnelReachable(currentArgoDomain);
    if (ok === false) {
      await new Promise((r) => setTimeout(r, 20000)); // 复查一次，排除偶发抖动
      ok = await checkTunnelReachable(currentArgoDomain);
    }
    if (ok === false) {
      await restartAll(`tunnel ${currentArgoDomain} unreachable`);
    } else if (ok === null) {
      console.log('[watchdog] DNS error on this host, check skipped');
    }
  } catch (err) {
    console.error('[watchdog] error:', err && err.message ? err.message : err);
  } finally {
    watchdogBusy = false;
  }
}

function startWatchdog() {
  if (!(WATCHDOG_INTERVAL_MIN > 0)) return;
  console.log(`[watchdog] enabled, checking every ${WATCHDOG_INTERVAL_MIN} min`);
  setInterval(watchdogTick, WATCHDOG_INTERVAL_MIN * 60 * 1000);
}

async function startserver() {
  try {
    console.log(`Variables loaded from .env: ${ENV_LOADED.join(', ') || '(none)'}`);
    if (CONNECT_MODE && !FORCE_WS && !FORCE_ARGO) console.log(`Unknown CONNECT_MODE "${CONNECT_MODE}", use ws or argo. Falling back to automatic selection.`);
    if (FORCE_WS && !WS_DOMAIN) console.log('CONNECT_MODE=ws needs WS_DOMAIN (your platform https domain), falling back to Cloudflare tunnel.');
    const fixedTunnel = !!(ARGO_AUTH && ARGO_DOMAIN);
    console.log(`Connect mode: ${WS_MODE ? `ws direct via https://${WS_DOMAIN}` : `${fixedTunnel ? 'fixed' : 'quick'} Cloudflare tunnel${!FORCE_ARGO && WS_DOMAIN ? `, falls back to ws direct via https://${WS_DOMAIN} if it cannot connect` : ''}`}${CONNECT_MODE ? ` (CONNECT_MODE=${CONNECT_MODE})` : ''}`);
    cleanupOldFiles();
    if (!WS_MODE) argoType();
    deleteNodes();

    await prepareConfig();
    await downloadFilesAndRun();
    if (WS_MODE) {
      console.log(`WS mode: using https://${WS_DOMAIN} (cloudflared disabled)`);
      currentArgoDomain = WS_DOMAIN;
      await generateLinks(WS_DOMAIN);
    } else {
      await finishTunnelStartup(await extractDomains());
    }
    await sendTelegram();
    await AddVisitTask();
  } catch (error) {
    console.error('Error in startserver:', error);
  } finally {
    // 等隧道流程结束后再开始90秒清理计时，避免清理时把日志文件删掉
    cleanFiles();
    startWatchdog();
  }
}
startserver().catch(error => {
  console.error('Unhandled error in startserver:', error);
});

// 从本机向自己的公网域名发起一次 WebSocket 握手，检查平台代理是否放行 Upgrade
function wsSelfTest(domain) {
  return new Promise((resolve) => {
    const req = https.request({
      host: domain, port: 443, path: '/vless-argo', method: 'GET', timeout: 10000,
      headers: { Connection: 'Upgrade', Upgrade: 'websocket', 'Sec-WebSocket-Version': '13', 'Sec-WebSocket-Key': crypto.randomBytes(16).toString('base64') },
    });
    req.on('upgrade', (res, sock) => { sock.destroy(); resolve('OK (101 Switching Protocols)'); });
    req.on('response', (res) => { res.resume(); resolve(`FAIL (HTTP ${res.statusCode}: platform proxy did not pass the WebSocket upgrade)`); });
    req.on('timeout', () => { req.destroy(); resolve('FAIL (timeout)'); });
    req.on('error', (e) => resolve(`ERROR (${e.code || e.message})`));
    req.end();
  });
}

// 创建 http 服务器
const server = http.createServer(async (req, res) => {
  const urlPath = req.url.split('?')[0];

  // 订阅路由
  if (urlPath === `/${SUB_PATH}`) {
    if (subContent) {
      res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end(subContent);
    } else {
      try {
        const fileContent = fs.readFileSync(subPath, 'utf-8');
        res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end(fileContent);
      } catch (err) {
        res.writeHead(503, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('Subscription content not yet available, please try again later.');
      }
    }
    return;
  }

  // 状态页(用UUID作为路径密钥)：控制台没有日志时用来排查
  if (urlPath === `/status/${UUID}`) {
    const pids = (n) => { const r = findPids(n); return r === null ? 'unknown' : r.length; };
    let probe = 'n/a';
    let wsTest = '';
    if (WS_MODE) {
      wsTest = await wsSelfTest(WS_DOMAIN);
    } else if (currentArgoDomain) {
      const r = await checkTunnelReachable(currentArgoDomain);
      probe = `${r === true ? 'OK' : r === false ? 'FAIL' : 'SKIPPED(dns)'} (${watchdogState.lastProbe})`;
    }
    const out = [
      `build: v10 (auto fallback to WS)`,
      `now: ${new Date().toISOString()}`,
      `uptime: ${Math.round(process.uptime())}s`,
      `mode: ${WS_MODE ? `WS direct via https://${WS_DOMAIN}` : 'Cloudflare tunnel'}${fallbackReason ? ` (fell back: ${fallbackReason})` : ''}${CONNECT_MODE ? ` [CONNECT_MODE=${CONNECT_MODE}]` : ''}`,
      WS_MODE ? `WebSocket self-test: ${wsTest}` : `tunnel domain: ${currentArgoDomain || '(none)'}`,
      WS_MODE ? '' : `live tunnel probe: ${probe}`,
      `processes: web=${pids(webName)}${WS_MODE ? '' : ` tunnel=${pids(botName)}`}`,
      `files: web=${fs.existsSync(webPath)}${WS_MODE ? '' : ` bot=${fs.existsSync(botPath)}`}`,
      `watchdog: every ${WATCHDOG_INTERVAL_MIN}min, restarts=${watchdogState.restarts}, lastCheck=${watchdogState.lastCheck || '-'}, lastRestart=${watchdogState.lastRestartAt || '-'} (${watchdogState.lastRestartReason || '-'})`,
      WS_MODE ? `node address=${WS_DOMAIN}:443` : `CFIP=${CFIP}:${CFPORT}`,
      '',
      '--- recent logs ---',
      LOG_BUFFER.slice(-150).join('\n'),
      '',
      '--- boot.log (tail) ---',
      readTail(bootLogPath, 25) || '(empty or missing)',
      '',
      '--- boot.err (tail) ---',
      readTail(bootErrPath, 25) || '(empty or missing)',
    ].join('\n');
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8', 'Cache-Control': 'no-store' });
    res.end(out);
    return;
  }

  // 根路由: /
  if (urlPath === '/') {
    try {
      const filePath = path.join(__dirname, 'index.html');
      const data = await fs.promises.readFile(filePath, 'utf8');
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(data);
    } catch (err) {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end("Hello world!<br><br>You can access /{SUB_PATH}(Default: /sub) to get your nodes!");
    }
    return;
  }

  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Not Found');
});

// WebSocket 转发：把平台反向代理送来的 ws 连接按路径转给本机 xray
const WS_ROUTES = [['/vless-argo', 3002], ['/vmess-argo', 3003], ['/trojan-argo', 3004]];
function handleUpgrade(req, socket, head) {
  const urlPath = (req.url || '').split('?')[0];
  const route = WS_ROUTES.find(([p]) => p === urlPath);
  if (!route) { socket.destroy(); return; }
  const upstream = net.connect(route[1], '127.0.0.1');
  const closeBoth = () => { socket.destroy(); upstream.destroy(); };
  socket.on('error', closeBoth);
  upstream.on('error', closeBoth);
  socket.on('close', closeBoth);
  upstream.on('close', closeBoth);
  socket.setNoDelay(true);
  upstream.setNoDelay(true);
  upstream.on('connect', () => {
    let raw = `${req.method} ${req.url} HTTP/${req.httpVersion}\r\n`;
    for (let i = 0; i < req.rawHeaders.length; i += 2) raw += `${req.rawHeaders[i]}: ${req.rawHeaders[i + 1]}\r\n`;
    upstream.write(raw + '\r\n');
    if (head && head.length) upstream.write(head);
    socket.pipe(upstream);
    upstream.pipe(socket);
  });
}
server.on('upgrade', handleUpgrade);

server.listen(PORT, () => alwaysLog(`http server is running on ${PORT}!`));
