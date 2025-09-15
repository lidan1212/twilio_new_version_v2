#!/usr/bin/env node
// Usage:
//   TWILIO_ACCOUNT_SID=... TWILIO_AUTH_TOKEN=... TWIML_APP_SID=... MESSAGE_WEBHOOK_URL=https://YOUR-HOST/sms/incoming \
//   node scripts/configure-number.js +15551234567

const processExit = (code, msg) => { if (msg) console.log(msg); process.exit(code); };

async function main(){
  const [,, phone ] = process.argv;
  const accountSid = process.env.TWILIO_ACCOUNT_SID;
  const authToken = process.env.TWILIO_AUTH_TOKEN;
  const twimlAppSid = process.env.TWIML_APP_SID;
  const smsUrl = process.env.MESSAGE_WEBHOOK_URL || process.env.SMS_WEBHOOK_URL;
  if (!accountSid || !authToken) processExit(1, 'Missing TWILIO_ACCOUNT_SID or TWILIO_AUTH_TOKEN');
  if (!twimlAppSid) processExit(1, 'Missing TWIML_APP_SID');
  if (!smsUrl) processExit(1, 'Missing MESSAGE_WEBHOOK_URL (or SMS_WEBHOOK_URL)');
  if (!phone) processExit(1, 'Usage: node scripts/configure-number.js +15551234567');

  const twilio = require('twilio');
  const client = twilio(accountSid, authToken);
  try {
    const list = await client.incomingPhoneNumbers.list({ phoneNumber: phone });
    if (!list || list.length === 0) processExit(1, `Phone number not found in account: ${phone}`);
    const sid = list[0].sid;
    await client.incomingPhoneNumbers(sid).update({
      voiceApplicationSid: twimlAppSid,
      smsMethod: 'POST',
      smsUrl: smsUrl,
    });
    console.log('Success! Updated:', { sid, phone, twimlAppSid, smsUrl });
  } catch (e) {
    console.error('Error updating number:', e && e.message ? e.message : e);
    process.exit(1);
  }
}

main();

