// Configuration loaded securely from Apps Script Properties 
var SCRIPT_PROPS = PropertiesService.getScriptProperties();
var BOT_TOKEN = SCRIPT_PROPS.getProperty('TELEGRAM_BOT_TOKEN');
var ALLOWED_GROUP_IDS = (SCRIPT_PROPS.getProperty('TELEGRAM_ALLOWED_GROUP_IDS') || '')
  .split(',')
  .map(function (id) { return id.trim(); })
  .filter(Boolean);
var SHEET_NAME = SCRIPT_PROPS.getProperty('SHEET_NAME') || 'Sheet1';

// Main webhook entry point from Telegram
function doPost(e) {
  try {
    var update = JSON.parse(e.postData.contents);

    if (update.callback_query) {
      handleCallbackQuery(update.callback_query);
      return;
    }

    if (update.message && update.message.text) {
      handleTextMessage(update.message);
    }
  } catch (err) {
    Logger.log('Error doPost: ' + err);
  }
}

function handleTextMessage(message) {
  var chatId = String(message.chat.id);
  Logger.log('Incoming chatId: ' + chatId);
  if (ALLOWED_GROUP_IDS.indexOf(chatId) === -1) return;

  var parts = message.text.trim().split(/\s+/);
  var command = parts[0].toLowerCase().split('@')[0];

  var sheet = SpreadsheetApp.getActiveSpreadsheet().getSheetByName(SHEET_NAME);
  var data = sheet.getDataRange().getValues();
  var latestFields = getLatestFieldsMap(data);

  // /help or /start
  if (command === '/help' || command === '/start') {
    var helpMsg = `🤖 <b>DAFTAR MENU BOT MANAJEMEN LAHAN</b>

- <code>/lahan</code> — Cek status semua lahan
- <code>/fase_tumbuh</code> — Ubah fase pertumbuhan 
- <code>/tanam FLD-01 cabai_rawit [YYYY-MM-DD]</code> — Mulai tanam baru
- <code>/panen FLD-01 [YYYY-MM-DD]</code> — Catat panen selesai`;
    sendReply(chatId, helpMsg);
    return;
  }

  // /lahan
  if (command === '/lahan') {
    var lines = ['<b>STATUS LAHAN SAAT INI</b>\n'];
    var fieldIds = Object.keys(latestFields);

    if (fieldIds.length === 0) {
      sendReply(chatId, 'Belum ada data lahan di Google Sheet.');
      return;
    }

    for (var i = 0; i < fieldIds.length; i++) {
      var row = latestFields[fieldIds[i]];
      var fid = row[0];
      var crop = row[6] || '-';
      var plantDate = formatDate(row[7]) || '-';
      var stage = row[8] || '-';             // Kolom I: growth_stage
      var harvestDate = formatDate(row[9]) || '-'; // Kolom J: harvest_date

      lines.push(
        `<b>Field ID :</b> ${fid}\n` +
        `<b>Tanaman :</b> ${crop}\n` +
        `<b>Tanggal Tanam :</b> ${plantDate}\n` +
        `<b>Tanggal Panen :</b> ${harvestDate}\n` +
        `<b>Tahap Pertumbuhan :</b> <code>${stage}</code>\n`
      );
    }
    sendReply(chatId, lines.join('\n'));
    return;
  }

  // /fase_tumbuh
  if (command === '/fase_tumbuh') {
    if (parts.length === 1) {
      var fieldButtons = [];
      var fieldIds = Object.keys(latestFields);

      for (var i = 0; i < fieldIds.length; i++) {
        var row = latestFields[fieldIds[i]];
        var fid = row[0];
        var crop = row[6];
        var harvestDate = row[9]; // Kolom J: harvest_date
        if (!harvestDate) {
          fieldButtons.push([
            { text: fid + ' (' + crop + ')', callback_data: 'pick_field:' + fid }
          ]);
        }
      }
      if (fieldButtons.length === 0) {
        sendReply(chatId, 'Tidak ada lahan aktif yang sedang ditanami saat ini.');
        return;
      }
      sendReply(chatId, 'Pilih lahan berikut:', {
        inline_keyboard: fieldButtons
      });
      return;
    }

    var targetFieldId = parts[1].toUpperCase();
    var latestRow = latestFields[targetFieldId];
    if (!latestRow) {
      sendReply(chatId, 'Lahan <code>' + targetFieldId + '</code> tidak ditemukan.');
      return;
    }
    var currentStage = latestRow[8]; // Kolom I: growth_stage
    sendReply(
      chatId,
      'Pilih growth stage baru untuk <b>' + targetFieldId + '</b> (saat ini: <code>' + currentStage + '</code>):',
      buildStageKeyboard(targetFieldId)
    );
    return;
  }

  // /tanam
  if (command === '/tanam') {
    if (parts.length < 3) {
      sendReply(chatId, 'Format salah.\nGunakan: <code>/tanam FLD-01 cabai_rawit 2026-11-21</code>');
      return;
    }
    var targetFieldId = parts[1].toUpperCase();
    var latestRow = latestFields[targetFieldId];
    if (!latestRow) {
      sendReply(chatId, 'Lahan <code>' + targetFieldId + '</code> belum terdaftar di Google Sheet.');
      return;
    }

    var cropName = parts[2].toLowerCase();
    var plantDate = parts[3] || getTodayJakarta();

    sheet.appendRow([
      latestRow[0],         // A: field_id
      latestRow[1],         // B: south
      latestRow[2],         // C: west
      latestRow[3],         // D: north
      latestRow[4],         // E: east
      latestRow[5],         // F: area_m2
      cropName,             // G: crop
      plantDate,            // H: planting_date
      'initial',            // I: growth_stage
      '',                   // J: harvest_date
      getNowJakarta()       // K: updated_at
    ]);

    sendReply(
      chatId,
      '<b>Musim Tanam Baru Dicatat</b>\n' +
        '• Lahan: <b>' + targetFieldId + '</b>\n' +
        '• Tanaman: <b>' + cropName + '</b>\n' +
        '• Tanggal Tanam: <code>' + plantDate + '</code> (Stage: <code>initial</code>)'
    );
    return;
  }

  // /panen
  if (command === '/panen') {
    if (parts.length < 2) {
      sendReply(chatId, 'Format salah.\nGunakan: <code>/panen FLD-01 2026-11-21</code>');
      return;
    }
    var targetFieldId = parts[1].toUpperCase();
    var latestRow = latestFields[targetFieldId];
    if (!latestRow) {
      sendReply(chatId, 'Lahan <code>' + targetFieldId + '</code> tidak ditemukan.');
      return;
    }
    var harvestDate = parts[2] || getTodayJakarta();

    sheet.appendRow([
      latestRow[0],             // A: field_id
      latestRow[1],             // B: south
      latestRow[2],             // C: west
      latestRow[3],             // D: north
      latestRow[4],             // E: east
      latestRow[5],             // F: area_m2
      latestRow[6],             // G: crop
      formatDate(latestRow[7]), // H: planting_date
      latestRow[8],             // I: growth_stage
      harvestDate,              // J: harvest_date
      getNowJakarta()           // K: updated_at
    ]);

    sendReply(
      chatId,
      '<b>Panen Dicatat</b>\n' +
        '- Lahan: <b>' + targetFieldId + '</b>\n' +
        '- Tanggal Panen: <code>' + harvestDate + '</code>'
    );
  }
}

// Handle inline keyboard button clicks
function handleCallbackQuery(cb) {
  var chatId = String(cb.message.chat.id);
  if (ALLOWED_GROUP_IDS.indexOf(chatId) === -1) return;

  var messageId = cb.message.message_id;
  var callbackId = cb.id;
  var cbParts = cb.data.split(':');
  var action = cbParts[0];
  var targetFieldId = cbParts[1];
  var newStage = cbParts[2];

  var sheet = SpreadsheetApp.getActiveSpreadsheet().getSheetByName(SHEET_NAME);
  var data = sheet.getDataRange().getValues();
  var latestFields = getLatestFieldsMap(data);
  var latestRow = latestFields[targetFieldId];

  if (!latestRow) {
    answerCallback(callbackId, 'Lahan tidak ditemukan!');
    return;
  }

  if (action === 'pick_field') {
    var currentStage = latestRow[8]; // Kolom I: growth_stage
    answerCallback(callbackId, 'Dipilih: ' + targetFieldId);
    editMessage(
      chatId,
      messageId,
      'Pilih growth stage baru untuk <b>' + targetFieldId + '</b> (saat ini: <code>' + currentStage + '</code>):',
      buildStageKeyboard(targetFieldId)
    );
    return;
  }

  if (action === 'set_stage') {
    var oldStage = latestRow[8]; // Kolom I: growth_stage

    sheet.appendRow([
      latestRow[0],             // A: field_id
      latestRow[1],             // B: south
      latestRow[2],             // C: west
      latestRow[3],             // D: north
      latestRow[4],             // E: east
      latestRow[5],             // F: area_m2
      latestRow[6],             // G: crop
      formatDate(latestRow[7]), // H: planting_date
      newStage,                 // I: growth_stage baru
      formatDate(latestRow[9]), // J: harvest_date
      getNowJakarta()           // K: updated_at
    ]);

    answerCallback(callbackId, 'Diubah ke ' + newStage);
    editMessage(
      chatId,
      messageId,
      '<b>Growth Stage Diperbarui</b>\n' +
        '• Lahan: <b>' + targetFieldId + '</b>\n' +
        '• Perubahan: <code>' + oldStage + '</code> ➡️ <code>' + newStage + '</code>'
    );
  }
}

// Helper functions
function getLatestFieldsMap(data) {
  var map = {};
  for (var i = 1; i < data.length; i++) {
    var fid = String(data[i][0]).trim().toUpperCase();
    if (fid) {
      map[fid] = data[i];
    }
  }
  return map;
}

function buildStageKeyboard(fieldId) {
  return {
    inline_keyboard: [
      [{ text: '🌱 Initial (Awal Tanam)', callback_data: 'set_stage:' + fieldId + ':initial' }],
      [{ text: '🌿 Development (Pertumbuhan)', callback_data: 'set_stage:' + fieldId + ':development' }],
      [{ text: '🌸 Mid Season (Berbunga/Berbuah)', callback_data: 'set_stage:' + fieldId + ':mid_season' }],
      [{ text: '🌾 Late Season (Pematangan)', callback_data: 'set_stage:' + fieldId + ':late_season' }]
    ]
  };
}

function sendReply(chatId, text, replyMarkup) {
  var payload = { chat_id: chatId, text: text, parse_mode: 'HTML' };
  if (replyMarkup) payload.reply_markup = replyMarkup;

  UrlFetchApp.fetch('https://api.telegram.org/bot' + BOT_TOKEN + '/sendMessage', {
    method: 'post',
    contentType: 'application/json',
    payload: JSON.stringify(payload)
  });
}

function answerCallback(callbackQueryId, text) {
  UrlFetchApp.fetch('https://api.telegram.org/bot' + BOT_TOKEN + '/answerCallbackQuery', {
    method: 'post',
    contentType: 'application/json',
    payload: JSON.stringify({ callback_query_id: callbackQueryId, text: text })
  });
}

function editMessage(chatId, messageId, newText, replyMarkup) {
  var payload = {
    chat_id: chatId,
    message_id: messageId,
    text: newText,
    parse_mode: 'HTML'
  };
  if (replyMarkup) payload.reply_markup = replyMarkup;

  UrlFetchApp.fetch('https://api.telegram.org/bot' + BOT_TOKEN + '/editMessageText', {
    method: 'post',
    contentType: 'application/json',
    payload: JSON.stringify(payload)
  });
}

function getTodayJakarta() {
  return Utilities.formatDate(new Date(), 'Asia/Jakarta', 'yyyy-MM-dd');
}

function getNowJakarta() {
  return Utilities.formatDate(new Date(), 'Asia/Jakarta', 'yyyy-MM-dd HH:mm:ss');
}

function formatDate(val) {
  if (val instanceof Date) {
    return Utilities.formatDate(val, 'Asia/Jakarta', 'yyyy-MM-dd');
  }
  return val || '';
}