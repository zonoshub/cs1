// Kullanım: node make-admin.js <şifre>  → ADMIN_SALT ve ADMIN_HASH değerlerini yazdırır
const c = require('crypto'), pw = process.argv[2];
if (!pw) { console.log('Kullanım: node make-admin.js <şifre>'); process.exit(1); }
const salt = c.randomBytes(16).toString('hex');
const hash = c.scryptSync(pw, Buffer.from(salt, 'hex'), 64, { N: 32768, r: 8, p: 1, maxmem: 128 * 1024 * 1024 }).toString('hex');
console.log('ADMIN_SALT=' + salt + '\nADMIN_HASH=' + hash);
