// Quick boot test
process.env.PORT = '3099';
require('./server.js');
setTimeout(() => {
  console.log('BOOT OK');
  process.exit(0);
}, 2000);
