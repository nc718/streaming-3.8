import express from 'express';
import http from 'node:http';
import crypto from 'node:crypto';
import { spawn } from 'node:child_process';
import { createRequire } from 'node:module';
import { Readable } from 'node:stream';
import WebSocket, { WebSocketServer } from 'ws';

const require = createRequire(import.meta.url);
const FFMPEG_PATH = process.env.FFMPEG_PATH || require('ffmpeg-static');
const MUSIC_SOURCE_BASE_URL = 'https://shir-bot.ze-kal.top';
const MUSIC_SEARCH_INDEX_URL = new URL('/assets/data/search-index.json', MUSIC_SOURCE_BASE_URL);
const MUSIC_SOURCE_REQUEST_TIMEOUT_MS = 15_000;
const PORT = Number(process.env.PORT) || 3000;
const GEMINI_API_KEY = String(process.env.GEMINI_API_KEY || '').trim();
const STREAM_SECRET = String(process.env.STREAM_SECRET || '').trim();
const GEMINI_LIVE_MODEL = String(process.env.GEMINI_LIVE_MODEL || 'gemini-4-live').trim();
const GEMINI_VOICE = String(process.env.GEMINI_VOICE || 'Sadaltager').trim();
const SYSTEM_INSTRUCTION = String(process.env.SYSTEM_INSTRUCTION || 'אתה עוזר קולי בעברית לשיחות טלפון. דבר בעברית טבעית, ובצורה מכובדת, אם נדרש להאריך בתשובה אל תימנע מלעשות זאת.').trim();
const GROQ_API_KEY = String(process.env.GROQ_API_KEY || '').trim();
const GROQ_SEARCH_MODEL = String(process.env.GROQ_SEARCH_MODEL || 'openai/gpt-oss-120b').trim();

function getGroqApiKeys() {
  const keys = [];
  const add = value => {
    for (const key of String(value || '').split(',')) {
      const trimmed = key.trim();
      if (trimmed && !keys.includes(trimmed)) keys.push(trimmed);
    }
  };
  add(process.env.GROQ_API_KEYS);
  for (let i = 1; i <= 20; i++) add(process.env[`GROQ_API_KEY_${i}`]);
  add(process.env.GROQ_API_KEY);
  return keys;
}

function shouldTryNextGroqKey(status, detail) {
  if ([401, 402, 403, 429, 500, 502, 503, 504].includes(status)) return true;
  return /(?:credit|quota|rate.?limit|too many|insufficient|unauthori[zs]ed|invalid.*api.*key)/iu.test(detail);
}
const MUSIC_MAX_SECONDS = Math.max(60, Number(process.env.MUSIC_MAX_MIN) || 10) * 60;
const BARGE_IN_RMS = Number(process.env.BARGE_IN_RMS) || 800;
const BARGE_IN_FRAMES = Math.max(1, Number(process.env.BARGE_IN_FRAMES) || 3);
const PBX_AUDIO_FRAME_BYTES = 320;
const PBX_AUDIO_FRAME_MS = 20;
const PBX_AUDIO_BYTES_PER_SECOND = 8000 * 2;
const MAX_PBX_AUDIO_QUEUE_SECONDS = 30;
const MAX_PBX_AUDIO_QUEUE_BYTES = MAX_PBX_AUDIO_QUEUE_SECONDS * PBX_AUDIO_BYTES_PER_SECOND;
const OPENING_GREETING = 'שלום, איך אוכל לעזור לך היום?';
const MUSIC_PLAYBACK_ENABLED = !!FFMPEG_PATH;
const SEARCH_TOOL = {
  functionDeclarations: [{
    name: 'search_web',
    description: 'חפש מידע עדכני באינטרנט כאשר המשתמש מבקש מידע עדכני, חדשות, או תשובה שדורשת חיפוש ברשת. אחרי קבלת התוצאות, ענה למשתמש בעברית בצורה טבעית וציין מקורות רלוונטיים.',
    parameters: {
      type: 'OBJECT',
      properties: {
        query: {
          type: 'STRING',
          description: 'שאילתת חיפוש תמציתית וברורה בעברית או באנגלית, לפי הצורך.'
        }
      },
      required: ['query']
    }
  }]
};
const PLAY_MUSIC_TOOL = {
  functionDeclarations: [{
    name: 'play_music',
    description: 'חפש שיר בקטלוג המוזיקה המורשה של Shir Bot והשמע אותו מיד למתקשר. הפעל רק כאשר המשתמש מבקש במפורש לנגן או להשמיע מוזיקה. שלח מילות מפתח קצרות ומדויקות, כולל שם השיר או האמן.',
    parameters: {
      type: 'OBJECT',
      properties: {
        query: {
          type: 'STRING',
          description: 'שם השיר, האמן או סגנון המוזיקה שהמשתמש ביקש.'
        }
      },
      required: ['query']
    }
  }]
};

function getHtmlAttribute(tag, name) {
  const escapedName = name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const match = tag.match(new RegExp(`\\b${escapedName}\\s*=\\s*(?:"([^"]*)"|'([^']*)'|([^\\s>]+))`, 'iu'));
  return match ? (match[1] ?? match[2] ?? match[3]) : '';
}

function decodeHtmlEntities(value) {
  return value
    .replace(/&amp;/giu, '&')
    .replace(/&quot;/giu, '"')
    .replace(/&#39;|&apos;/giu, '\'')
    .replace(/&lt;/giu, '<')
    .replace(/&gt;/giu, '>');
}

function getMusicDownloadUrl(html, songUrl) {
  for (const header of html.matchAll(/<header\b[^>]*>/giu)) {
    const tag = header[0];
    if (getHtmlAttribute(tag, 'class').split(/\s+/u).includes('song-hero')) {
      const driveId = getHtmlAttribute(tag, 'data-drive-id');
      if (driveId) {
        return `https://drive.google.com/uc?export=download&id=${encodeURIComponent(driveId)}`;
      }
    }
  }

  for (const anchor of html.matchAll(/<a\b[^>]*>[\s\S]*?<\/a\s*>/giu)) {
    const tag = anchor[0].match(/^<a\b[^>]*>/iu)?.[0] || '';
    const href = decodeHtmlEntities(getHtmlAttribute(tag, 'href'));
    if (!href) continue;

    const label = anchor[0].slice(tag.length).replace(/<[^>]*>/gu, '').toLowerCase();
    if (!label.includes('הורד') && !label.includes('download') && !/\.mp3(?:$|[?#])/iu.test(href)) continue;

    const url = new URL(href, songUrl);
    if (
      url.protocol === 'https:'
      && (url.hostname === new URL(MUSIC_SOURCE_BASE_URL).hostname || url.hostname === 'drive.google.com')
    ) {
      return url.href;
    }
  }

  return null;
}

async function fetchMusicResponse(url, signal) {
  const timeoutController = new AbortController();
  const timeout = setTimeout(
    () => timeoutController.abort(new Error('Music source request timed out')),
    MUSIC_SOURCE_REQUEST_TIMEOUT_MS
  );
  let response;
  try {
    response = await fetch(url, {
      signal: AbortSignal.any([signal, timeoutController.signal])
    });
  } finally {
    clearTimeout(timeout);
  }
  if (!response.ok) {
    throw new Error(`Music source returned HTTP ${response.status}`);
  }
  return response;
}

async function findMusicTracks(query, signal) {
  const response = await fetchMusicResponse(MUSIC_SEARCH_INDEX_URL, signal);
  const index = await response.json();
  if (!Array.isArray(index?.artists) || !Array.isArray(index?.songs)) {
    throw new Error('Music source returned an invalid search index');
  }

  const artistNames = index.artists.map(artist => Array.isArray(artist) ? String(artist[0] || '') : '');
  const normalizedQuery = query.toLocaleLowerCase();
  const queryTerms = normalizedQuery.split(/\s+/u).filter(Boolean);
  const seenIds = new Set();
  const tracks = [];

  for (const entry of index.songs) {
    if (!Array.isArray(entry) || entry.length < 5 || !entry[4]) continue;
    const [rawId, rawTitle, , artistIndex] = entry;
    const id = String(rawId ?? '');
    const title = String(rawTitle ?? '');
    if (!/^[\w-]+$/u.test(id) || !title) continue;

    const artist = artistNames[artistIndex] || 'Unknown';
    const searchableText = `${title} ${artist}`.toLocaleLowerCase();
    if (
      seenIds.has(id)
      || !queryTerms.every(term => searchableText.includes(term))
    ) {
      continue;
    }

    seenIds.add(id);
    tracks.push({ id, title, artist });
    if (tracks.length === 5) break;
  }

  return tracks;
}

function pcm8kTo16k(buffer) {
  if (!buffer.length) return Buffer.alloc(0);
  const out = Buffer.alloc(buffer.length * 2);
  for (let i = 0; i < buffer.length - 1; i += 2) {
    const sample = buffer.readInt16LE(i);
    out.writeInt16LE(sample, i * 2);
    out.writeInt16LE(sample, i * 2 + 2);
  }
  return out;
}

function pcm24kTo8k(buffer) {
  if (!buffer.length) return Buffer.alloc(0);
  const frame = 6;
  const count = Math.floor(buffer.length / frame);
  const out = Buffer.alloc(count * 2);
  for (let i = 0; i < count; i++) {
    let sum = 0;
    for (let j = 0; j < 3; j++) sum += buffer.readInt16LE(i * frame + j * 2);
    out.writeInt16LE(Math.round(sum / 3), i * 2);
  }
  return out;
}

function pcmRms(buffer) {
  const samples = Math.floor(buffer.length / 2);
  if (!samples) return 0;
  let sum = 0;
  for (let i = 0; i < samples; i++) {
    const sample = buffer.readInt16LE(i * 2);
    sum += sample * sample;
  }
  return Math.sqrt(sum / samples);
}

const app = express();
app.get('/', (_req, res) => res.type('text/plain').send('ok'));
app.get('/health', (_req, res) => res.status(200).json({
  ok: true,
  geminiConfigured: !!GEMINI_API_KEY,
  webSearchConfigured: getGroqApiKeys().length > 0,
  groqApiKeyCount: getGroqApiKeys().length,
  musicPlaybackConfigured: MUSIC_PLAYBACK_ENABLED
}));

const server = http.createServer(app);
const wss = new WebSocketServer({ noServer: true, maxPayload: 512 * 1024 });

server.on('upgrade', (req, socket, head) => {
  if (req.url !== '/voice') {
    socket.destroy();
    return;
  }

  const authorization = String(req.headers.authorization || '').trim();
  if (STREAM_SECRET && authorization !== `Bearer ${STREAM_SECRET}`) {
    socket.write('HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n');
    socket.destroy();
    return;
  }

  wss.handleUpgrade(req, socket, head, ws => wss.emit('connection', ws, req));
});

wss.on('connection', ws => {
  const call = { callId: '', caller: '', system: '', token: '', closing: false, startedAt: 0 };
  let gemini = null;
  let geminiReady = false;
  let callerAudioFrames = 0;
  let geminiResponseAudioChunks = 0;
  let geminiResponseAudioBytes = 0;
  let geminiResponseAudioRate = 24000;
  let droppingAssistantAudio = false;
  let aiSpeaking = false;
  let loudFrames = 0;
  let maxCallerRmsSinceLog = 0;
  const pbxAudioQueue = [];
  let pbxAudioQueueOffset = 0;
  let pbxAudioQueueBytes = 0;
  let pbxAudioQueuePeakBytes = 0;
  let pbxPlaybackTimer = null;
  let musicPlayback = null;

  const finishMusicPlayback = (playback, result, options = {}) => {
    if (playback.finished) return;
    playback.finished = true;
    if (musicPlayback === playback) musicPlayback = null;
    if (options.clearAudio) {
      pbxAudioQueue.length = 0;
      pbxAudioQueueOffset = 0;
      pbxAudioQueueBytes = 0;
      pbxAudioQueuePeakBytes = 0;
      aiSpeaking = false;
      if (pbxPlaybackTimer) {
        clearInterval(pbxPlaybackTimer);
        pbxPlaybackTimer = null;
      }
    }
    if (options.terminate) {
      playback.controller.abort();
      playback.source?.destroy();
      playback.child?.kill();
    }
    console.log(
      call.callId,
      'music playback ended:',
      result.status || result.error || 'unknown',
      'music source bytes:',
      playback.sourceBytes || 0,
      'decoded PCM bytes:',
      playback.decodedBytes || 0,
      'PBX audio bytes sent:',
      playback.pbxBytesSent || 0,
      'queued bytes remaining:',
      pbxAudioQueueBytes
    );
    playback.resolve(result);
  };

  const stopMusic = reason => {
    if (!musicPlayback) return;
    finishMusicPlayback(musicPlayback, {
      status: 'interrupted',
      title: musicPlayback.title,
      reason
    }, { terminate: true });
  };

  const resumeMusicDecoder = () => {
    if (
      musicPlayback?.outputPaused &&
      pbxAudioQueueBytes < PBX_AUDIO_BYTES_PER_SECOND
    ) {
      musicPlayback.outputPaused = false;
      musicPlayback.child.stdout.resume();
    }
  };

  const closeGemini = () => {
    if (gemini && gemini.readyState === WebSocket.OPEN) gemini.close();
  };

  const sendPBX = payload => {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify(payload));
    }
  };

  const sendClear = reason => {
    const hadPlayback = aiSpeaking || pbxAudioQueueBytes > 0 || !!musicPlayback;
    if (!hadPlayback) return;
    stopMusic(reason);
    aiSpeaking = false;
    pbxAudioQueue.length = 0;
    pbxAudioQueueOffset = 0;
    pbxAudioQueueBytes = 0;
    pbxAudioQueuePeakBytes = 0;
    pbxWsBufferedPeakBytes = 0;
    if (pbxPlaybackTimer) {
      clearInterval(pbxPlaybackTimer);
      pbxPlaybackTimer = null;
    }
    console.log(call.callId, 'clearing playback:', reason);
    sendPBX({ type: 'clear' });
  };

  const pumpPbxAudio = () => {
    if (ws.readyState !== WebSocket.OPEN) {
      if (pbxPlaybackTimer) clearInterval(pbxPlaybackTimer);
      pbxPlaybackTimer = null;
      return;
    }
    if (pbxAudioQueueBytes === 0) {
      if (pbxPlaybackTimer) clearInterval(pbxPlaybackTimer);
      pbxPlaybackTimer = null;
      aiSpeaking = false;
      pbxAudioFlushPending = false;
      console.log(
        call.callId,
        'PBX audio playback queue drained; peak queued seconds:',
        (pbxAudioQueuePeakBytes / PBX_AUDIO_BYTES_PER_SECOND).toFixed(2),
        'PBX WebSocket buffered bytes:',
        ws.bufferedAmount
      );
      pbxAudioQueuePeakBytes = 0;
      pbxWsBufferedPeakBytes = 0;
      if (musicPlayback?.processClosed) {
        finishMusicPlayback(musicPlayback, {
          status: 'finished',
          title: musicPlayback.title
        }, { terminate: true });
      }
      return;
    }

    const frameLength = Math.min(PBX_AUDIO_FRAME_BYTES, pbxAudioQueueBytes);
    if (frameLength < PBX_AUDIO_FRAME_BYTES && !pbxAudioFlushPending) return;
    const frame = Buffer.alloc(frameLength);
    let written = 0;
    while (written < frameLength) {
      const current = pbxAudioQueue[0];
      const available = current.length - pbxAudioQueueOffset;
      const take = Math.min(available, frameLength - written);
      current.copy(frame, written, pbxAudioQueueOffset, pbxAudioQueueOffset + take);
      written += take;
      pbxAudioQueueOffset += take;
      pbxAudioQueueBytes -= take;
      if (pbxAudioQueueOffset === current.length) {
        pbxAudioQueue.shift();
        pbxAudioQueueOffset = 0;
      }
    }
    ws.send(frame, { binary: true });
    if (musicPlayback) {
      musicPlayback.pbxBytesSent += frame.length;
      if (musicPlayback.pbxBytesSent === frame.length) {
        console.log(call.callId, 'first music audio frame sent to PBX:', frame.length, 'bytes');
      }
    }
    pbxWsBufferedPeakBytes = Math.max(pbxWsBufferedPeakBytes, ws.bufferedAmount);
    resumeMusicDecoder();
  };

  let pbxAudioFlushPending = false;
  let pbxWsBufferedPeakBytes = 0;
  const enqueuePbxAudio = audio => {
    if (!audio.length) return;
    if (pbxAudioQueueBytes + audio.length > MAX_PBX_AUDIO_QUEUE_BYTES) {
      console.error(
        call.callId,
        'PBX audio queue limit exceeded; stopping current response audio and keeping call open; queued seconds:',
        (pbxAudioQueueBytes / PBX_AUDIO_BYTES_PER_SECOND).toFixed(2),
        'incoming seconds:',
        (audio.length / PBX_AUDIO_BYTES_PER_SECOND).toFixed(2),
        'limit seconds:',
        MAX_PBX_AUDIO_QUEUE_SECONDS,
        'PBX WebSocket buffered bytes:',
        ws.bufferedAmount,
        'peak PBX WebSocket buffered bytes:',
        pbxWsBufferedPeakBytes
      );
      droppingAssistantAudio = true;
      sendClear('audio queue limit exceeded; current response will be partial');
      return;
    }
    pbxAudioQueue.push(audio);
    pbxAudioQueueBytes += audio.length;
    pbxAudioQueuePeakBytes = Math.max(pbxAudioQueuePeakBytes, pbxAudioQueueBytes);
    pbxAudioFlushPending = false;
    aiSpeaking = true;
    if (!pbxPlaybackTimer) pbxPlaybackTimer = setInterval(pumpPbxAudio, PBX_AUDIO_FRAME_MS);
  };

  const playMusic = async query => {
    if (!MUSIC_PLAYBACK_ENABLED) throw new Error('השמעת מוזיקה אינה זמינה: ממיר FFmpeg לא הותקן.');

    const searchQuery = String(query || '').trim().slice(0, 200);
    if (!searchQuery) throw new Error('לא התקבלה בקשת חיפוש שיר.');

    if (musicPlayback) sendClear('replacing current music playback');
    const controller = new AbortController();
    let playback;
    const playbackResult = new Promise(resolve => {
      playback = {
        controller,
        finished: false,
        outputPaused: false,
        processClosed: false,
        resolve,
        source: null,
        child: null,
        started: false,
        title: 'המוזיקה שביקשת',
        sourceBytes: 0,
        decodedBytes: 0,
        pbxBytesSent: 0
      };
      musicPlayback = playback;
    });

    try {
      console.log(
        call.callId,
        'music playback settings: barge-in RMS threshold:',
        BARGE_IN_RMS,
        'required consecutive frames:',
        BARGE_IN_FRAMES
      );
      const tracks = await findMusicTracks(searchQuery, controller.signal);
      if (playback.finished) return playbackResult;

      let selectedTrack = null;
      for (const track of tracks) {
        const songUrl = new URL(`/song/${encodeURIComponent(track.id)}/`, MUSIC_SOURCE_BASE_URL);
        const songPage = await fetchMusicResponse(songUrl, controller.signal);
        const downloadUrl = getMusicDownloadUrl(await songPage.text(), songUrl);
        if (playback.finished) return playbackResult;
        if (downloadUrl) {
          selectedTrack = { ...track, downloadUrl };
          break;
        }
        console.warn(call.callId, 'music catalog entry has no downloadable audio:', track.id);
      }
      if (!selectedTrack) {
        throw new Error('לא נמצא בקטלוג שיר זמין שמתאים לבקשה.');
      }

      const title = [selectedTrack.title, selectedTrack.artist].filter(Boolean).join(' - ').slice(0, 200);
      playback.title = title || 'השיר שביקשת';
      const sourceResponse = await fetchMusicResponse(selectedTrack.downloadUrl, controller.signal);
      if (playback.finished) return playbackResult;
      const contentType = sourceResponse.headers.get('content-type') || '';
      if (/^(?:text\/html|application\/json)\b/iu.test(contentType)) {
        throw new Error(`Music source returned an unsupported content type: ${contentType}`);
      }
      if (!sourceResponse.body) {
        throw new Error('Music source returned an empty response');
      }

      const child = spawn(FFMPEG_PATH, [
        '-nostdin', '-hide_banner', '-loglevel', 'error',
        '-i', 'pipe:0', '-vn', '-t', String(MUSIC_MAX_SECONDS),
        '-f', 's16le', '-acodec', 'pcm_s16le', '-ar', '8000', '-ac', '1',
        'pipe:1'
      ], { stdio: ['pipe', 'pipe', 'pipe'] });
      playback.child = child;
      playback.started = true;
      let decoderError = '';
      child.stderr.setEncoding('utf8');
      child.stderr.on('data', chunk => {
        decoderError = `${decoderError}${chunk}`.slice(-2000);
      });

      let carry = Buffer.alloc(0);
      child.stdout.on('data', chunk => {
        playback.decodedBytes += chunk.length;
        if (playback.decodedBytes === chunk.length) {
          console.log(call.callId, 'first decoded music audio received:', chunk.length, 'bytes');
        }
        const data = carry.length ? Buffer.concat([carry, chunk]) : chunk;
        const evenLength = data.length - (data.length % 2);
        if (evenLength) enqueuePbxAudio(data.subarray(0, evenLength));
        carry = evenLength < data.length ? data.subarray(evenLength) : Buffer.alloc(0);

        if (pbxAudioQueueBytes >= PBX_AUDIO_BYTES_PER_SECOND * 2) {
          playback.outputPaused = true;
          child.stdout.pause();
        }
      });

      child.on('error', error => {
        if (playback.finished) return;
        console.error(call.callId, 'music decoder failed:', error.message);
        finishMusicPlayback(playback, { error: 'ממיר האודיו לא הצליח להפעיל את השיר.' }, {
          clearAudio: true,
          terminate: true
        });
        sendPBX({ type: 'clear' });
      });

      child.on('close', (code, signal) => {
        if (playback.finished) return;
        console.log(
          call.callId,
          'music decoder closed; exit code:',
          code,
          'signal:',
          signal || 'none',
          'source bytes:',
          playback.sourceBytes,
          'decoded PCM bytes:',
          playback.decodedBytes,
          decoderError ? `FFmpeg: ${decoderError.trim()}` : ''
        );
        if (code !== 0) {
          finishMusicPlayback(playback, { error: 'פענוח השיר נכשל.' }, {
            clearAudio: true,
            terminate: true
          });
          sendPBX({ type: 'clear' });
          return;
        }
        playback.processClosed = true;
        pbxAudioFlushPending = true;
        if (pbxAudioQueueBytes === 0) {
          finishMusicPlayback(playback, { status: 'finished', title }, { terminate: true });
        } else if (!pbxPlaybackTimer) {
          pbxPlaybackTimer = setInterval(pumpPbxAudio, PBX_AUDIO_FRAME_MS);
        }
      });

      child.stdin.on('error', error => {
        if (!playback.finished) {
          console.error(call.callId, 'music input failed:', error.message);
        }
      });

      playback.source = Readable.fromWeb(sourceResponse.body);
      playback.source.on('error', error => {
        if (playback.finished) return;
        console.error(
          call.callId,
          'music source stream failed after bytes:',
          playback.sourceBytes,
          'code:',
          error.code || 'unknown',
          error.message,
          'cause:',
          error.cause?.message || 'not provided'
        );
        finishMusicPlayback(playback, { error: 'הורדת השיר נכשלה.' }, {
          clearAudio: true,
          terminate: true
        });
        sendPBX({ type: 'clear' });
      });
      playback.source.on('data', chunk => {
        playback.sourceBytes += chunk.length;
        if (playback.sourceBytes === chunk.length) {
          console.log(call.callId, 'first music source audio data received:', chunk.length, 'bytes');
        }
      });
      playback.source.on('end', () => {
        console.log(call.callId, 'music source stream ended; bytes:', playback.sourceBytes);
      });
      playback.source.pipe(child.stdin);
      console.log(call.callId, 'selected catalog track; audio stream requested:', title);
    } catch (error) {
      if (!playback.finished) {
        console.error(call.callId, 'catalog music playback failed:', error.message);
        finishMusicPlayback(playback, { error: 'חיפוש השיר או הכנת ההשמעה נכשלו.' }, {
          clearAudio: playback.started,
          terminate: true
        });
        if (playback.started) sendPBX({ type: 'clear' });
      }
    }
    return playbackResult;
  };

  const sendAudioToGemini = audio => {
    if (!geminiReady || !gemini || gemini.readyState !== WebSocket.OPEN) return;
    const pcm16k = pcm8kTo16k(audio);
    gemini.send(JSON.stringify({
      realtimeInput: {
        audio: { mimeType: 'audio/pcm;rate=16000', data: pcm16k.toString('base64') }
      }
    }));
  };

  const searchWebWithGroq = async query => {
    const keys = getGroqApiKeys();
    if (!keys.length) {
      throw new Error('חיפוש באינטרנט אינו מוגדר בשרת (חסרים GROQ_API_KEY או GROQ_API_KEYS).');
    }

    const failures = [];
    for (let index = 0; index < keys.length; index++) {
      let response;
      let result;
      try {
        response = await fetch('https://api.groq.com/openai/v1/chat/completions', {
          method: 'POST',
          headers: {
            Authorization: `Bearer ${keys[index]}`,
            'Content-Type': 'application/json'
          },
          body: JSON.stringify({
            model: GROQ_SEARCH_MODEL,
            messages: [
              {
                role: 'system',
                content: 'ענה בעברית. חפש באינטרנט מידע עדכני ורלוונטי לשאילתה. סכם את הממצאים בקצרה, הבחן בין עובדות לאי-ודאות, וכלול קישורים או שמות מקורות ככל שהם זמינים.'
              },
              { role: 'user', content: query }
            ],
            tools: [{ type: 'browser_search' }]
          }),
          signal: AbortSignal.timeout(30000)
        });
        result = await response.json().catch(() => null);
      } catch (error) {
        failures.push(`מפתח ${index + 1}: ${error.message}`);
        continue;
      }

      if (response.ok) {
        const content = result?.choices?.[0]?.message?.content;
        if (typeof content !== 'string' || !content.trim()) {
          failures.push(`מפתח ${index + 1}: Groq returned an empty search result`);
          continue;
        }
        if (index > 0) console.log(call.callId, 'Groq search succeeded with fallback key', index + 1);
        return content.trim().slice(0, 12000);
      }

      const detail = result?.error?.message || `Groq returned HTTP ${response.status}`;
      failures.push(`מפתח ${index + 1}: ${detail}`);
      if (index === keys.length - 1 || !shouldTryNextGroqKey(response.status, detail)) {
        throw new Error(detail);
      }
    }

    throw new Error(`כל מפתחות Groq שנבדקו נכשלו: ${failures.join('; ')}`);
  };

  const handleGeminiToolCalls = async toolCall => {
    const calls = toolCall?.functionCalls || [];
    for (const functionCall of calls) {
      let response;
      try {
        const query = typeof functionCall.args?.query === 'string'
          ? functionCall.args.query.trim()
          : '';
        if (functionCall.name === 'search_web') {
          if (!query || query.length > 1000) {
            throw new Error('שאילתת החיפוש ריקה או ארוכה מדי.');
          }
          console.log(call.callId, 'Gemini requested web search');
          response = { results: await searchWebWithGroq(query) };
        } else if (functionCall.name === 'play_music') {
          if (!query || query.length > 200) {
            throw new Error('בקשת השיר ריקה או ארוכה מדי.');
          }
          console.log(call.callId, 'Gemini requested music playback');
          response = await playMusic(query);
        } else {
          throw new Error(`Gemini requested an unsupported tool: ${functionCall.name}`);
        }
      } catch (error) {
        console.error(call.callId, 'Gemini tool failed:', error.message);
        response = { error: error.message };
      }

      if (geminiReady && gemini?.readyState === WebSocket.OPEN) {
        gemini.send(JSON.stringify({
          toolResponse: {
            functionResponses: [{
              id: functionCall.id,
              name: functionCall.name,
              response
            }]
          }
        }));
      }
    }
  };

  const openGemini = () => {
    if (!GEMINI_API_KEY) {
      console.error('GEMINI_API_KEY is missing');
      ws.close(1011, 'AI service not configured');
      return;
    }

    const endpoint = `wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1alpha.GenerativeService.BidiGenerateContent?key=${encodeURIComponent(GEMINI_API_KEY)}`;
    gemini = new WebSocket(endpoint);

    gemini.on('open', () => {
      console.log(call.callId, 'Gemini WebSocket opened; sending setup for', GEMINI_LIVE_MODEL);
      gemini.send(JSON.stringify({
        setup: {
          model: `models/${GEMINI_LIVE_MODEL}`,
          generationConfig: {
            responseModalities: ['AUDIO'],
            speechConfig: {
              voiceConfig: {
                prebuiltVoiceConfig: { voiceName: GEMINI_VOICE }
              }
            }
          },
          systemInstruction: {
            parts: [{
              text: `${SYSTEM_INSTRUCTION}\n\nכאשר המשתמש מבקש חיפוש באינטרנט או מידע עדכני, השתמש בכלי search_web במקום להמציא תשובה. לאחר קבלת התוצאות, נסח למשתמש תשובה קולית טבעית בעברית. אם החיפוש נכשל, הסבר זאת בקצרה ואל תציג תוצאות שלא התקבלו.${MUSIC_PLAYBACK_ENABLED ? '\n\nכאשר המשתמש מבקש במפורש לנגן שיר או מוזיקה, השתמש בכלי play_music. השרת יחפש בקטלוג המוזיקה המורשה של Shir Bot וישמיע את התוצאה המתאימה הראשונה ישירות לטלפון. אל תדבר מעל המוזיקה; לאחר סיום ההשמעה ציין בקצרה את שם השיר והאמן כפי שחזרו בתוצאות. אם המתקשר מתחיל לדבר, ההשמעה נעצרת והשיחה ממשיכה. אם לא נמצאה תוצאה זמינה שמתאימה לבקשה, הסבר זאת בקצרה.' : ''}`
            }]
          },
          tools: [SEARCH_TOOL, ...(MUSIC_PLAYBACK_ENABLED ? [PLAY_MUSIC_TOOL] : [])]
        }
      }));
    });

    gemini.on('message', raw => {
      let message;
      try { message = JSON.parse(raw.toString()); } catch { return; }

      if (message.setupComplete) {
        geminiReady = true;
        console.log(call.callId, 'Gemini setup complete');
        gemini.send(JSON.stringify({
          clientContent: {
            turns: [{ role: 'user', parts: [{ text: `פתח את השיחה ואמור בדיוק: "${OPENING_GREETING}"` }] }],
            turnComplete: true
          }
        }));
        return;
      }

      if (message.toolCall) {
        handleGeminiToolCalls(message.toolCall).catch(error => {
          console.error(call.callId, 'failed to handle Gemini tool call:', error.message);
        });
      }

      const serverContent = message.serverContent;
      if (serverContent?.interrupted) {
        console.log(
          call.callId,
          'Gemini reported interrupted response; audio chunks generated:',
          geminiResponseAudioChunks,
          'audio bytes generated:',
          geminiResponseAudioBytes
        );
        geminiResponseAudioChunks = 0;
        geminiResponseAudioBytes = 0;
        geminiResponseAudioRate = 24000;
        droppingAssistantAudio = false;
        sendClear('Gemini detected caller interruption');
      }

      const parts = serverContent?.modelTurn?.parts || [];
      for (const part of parts) {
        if (droppingAssistantAudio || musicPlayback) continue;
        const inline = part.inlineData || part.inline_data;
        const base64 = inline?.data;
        if (!base64) continue;
        const pcm = Buffer.from(base64, 'base64');
        if (geminiResponseAudioChunks === 0) {
          console.log(call.callId, 'Gemini response audio started');
        }
        geminiResponseAudioChunks++;
        geminiResponseAudioBytes += pcm.length;
        const pcmMime = inline.mimeType || inline.mime_type || '';
        const outputRate = Number(/rate=(\d+)/i.exec(pcmMime)?.[1]) || 24000;
        geminiResponseAudioRate = outputRate;
        const pcm8k = outputRate === 8000 ? pcm : pcm24kTo8k(pcm);
        if (ws.readyState === WebSocket.OPEN && pcm8k.length) {
          enqueuePbxAudio(pcm8k);
        }
      }

      if (serverContent?.turnComplete) {
        if (droppingAssistantAudio) {
          console.warn(call.callId, 'Gemini response audio was stopped after queue limit; call remains open');
          droppingAssistantAudio = false;
        }
        console.log(
          call.callId,
          'Gemini turn complete; audio chunks:',
          geminiResponseAudioChunks,
          'audio seconds:',
          (geminiResponseAudioBytes / (geminiResponseAudioRate * 2)).toFixed(2)
        );
        geminiResponseAudioChunks = 0;
        geminiResponseAudioBytes = 0;
        geminiResponseAudioRate = 24000;
        pbxAudioFlushPending = true;
        if (!pbxPlaybackTimer && pbxAudioQueueBytes > 0) {
          pbxPlaybackTimer = setInterval(pumpPbxAudio, PBX_AUDIO_FRAME_MS);
        }
      }

      if (message.error) {
        console.error(call.callId, 'gemini live error', message.error);
      }
    });

    gemini.on('close', (code, reason) => {
      geminiReady = false;
      const durationMs = call.startedAt ? Date.now() - call.startedAt : 0;
      console.log(call.callId, 'gemini live closed', code, reason.toString(), 'PBX state:', ws.readyState, 'call closing:', call.closing, 'duration ms:', durationMs);
      if (ws.readyState === WebSocket.OPEN && !call.closing) ws.close(1011, 'AI session closed');
    });

    gemini.on('error', error => {
      console.error(call.callId, 'gemini live websocket error', error.message);
    });
  };

  ws.on('message', (data, isBinary) => {
    if (isBinary) {
      const audio = Buffer.isBuffer(data) ? data : Buffer.from(data);
      if (audio.length < 2) return;
      const rms = pcmRms(audio);
      maxCallerRmsSinceLog = Math.max(maxCallerRmsSinceLog, rms);
      callerAudioFrames++;
      if (callerAudioFrames === 1 || callerAudioFrames % 250 === 0) {
        console.log(
          call.callId,
          'caller audio frames received:',
          callerAudioFrames,
          'latest frame bytes:',
          audio.length,
          'RMS:',
          Math.round(rms),
          'max RMS in interval:',
          Math.round(maxCallerRmsSinceLog),
          'sent to Gemini:',
          geminiReady
        );
        maxCallerRmsSinceLog = 0;
      }

      if (aiSpeaking || musicPlayback) {
        loudFrames = rms >= BARGE_IN_RMS ? loudFrames + 1 : 0;
        if (loudFrames >= BARGE_IN_FRAMES) {
          console.warn(
            call.callId,
            'barge-in threshold reached; RMS:',
            Math.round(rms),
            'threshold:',
            BARGE_IN_RMS,
            'consecutive frames:',
            loudFrames,
            'music active:',
            !!musicPlayback
          );
          sendClear('caller speech detected');
          loudFrames = 0;
        }
      } else {
        loudFrames = 0;
      }

      if (geminiReady) {
        sendAudioToGemini(audio);
      }
      return;
    }

    let message;
    try { message = JSON.parse(data.toString()); } catch (error) {
      console.error(call.callId, 'invalid JSON from PBX', error.message);
      return;
    }

    switch (message.type) {
      case 'start':
        Object.assign(call, {
          callId: String(message.callId || ''),
          caller: String(message.caller || ''),
          system: String(message.system || ''),
          token: String(message.token || ''),
          startedAt: Date.now()
        });
        console.log(call.callId, 'PBX streaming call started', call.caller, call.system);
        openGemini();
        break;

      case 'dtmf':
        if (!geminiReady || !gemini || gemini.readyState !== WebSocket.OPEN) break;
        gemini.send(JSON.stringify({ clientContent: { turns: [{ role: 'user', parts: [{ text: `המתקשר הקיש את המקש ${String(message.digit || '').slice(0, 1)}.` }] }], turnComplete: true } }));
        break;

      case 'hangup':
        console.log(call.callId, 'PBX hangup received');
        call.closing = true;
        stopMusic('call ended');
        closeGemini();
        if (ws.readyState === WebSocket.OPEN) ws.close();
        break;

      default:
        console.log(call.callId, 'PBX event', message);
    }
  });

  ws.on('close', (code, reason) => {
    call.closing = true;
    const durationMs = call.startedAt ? Date.now() - call.startedAt : 0;
    console.log(call.callId, 'PBX websocket closed', code, reason.toString(), 'duration ms:', durationMs);
    stopMusic('call ended');
    closeGemini();
  });

  ws.on('error', error => console.error(call.callId, 'PBX websocket error', error.message));

  // Random local call identifier only as a fallback before PBX sends start.
  call.callId = crypto.randomUUID();
});

server.listen(PORT, () => {
  console.log(`Kav AI streaming server listening on port ${PORT}`);
});
