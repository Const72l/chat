require('dotenv').config()
const express = require('express')
const app = express()

const path = require('path')
const fs = require('fs')
const crypto = require('crypto')
const multer = require('multer')
const Database = require('better-sqlite3')

const html = path.join(__dirname, '/html');
app.use(express.static(html))

// ----------------------------------------------------------------------
// Attachments: stored on disk under ./uploads and served statically.
// ----------------------------------------------------------------------
const uploadsDir = path.join(__dirname, 'uploads');
if (!fs.existsSync(uploadsDir)) {
	fs.mkdirSync(uploadsDir, { recursive: true });
}
app.use('/uploads', express.static(uploadsDir));

const maxUploadSizeInMb = parseInt(process.env.MAX_UPLOAD_SIZE_MB || '10');

const storage = multer.diskStorage({
	destination: function (req, file, cb) {
		cb(null, uploadsDir);
	},
	filename: function (req, file, cb) {
		// Random name on disk - never trust/use the original filename as a path.
		const ext = path.extname(file.originalname).slice(0, 20);
		const safeName = crypto.randomBytes(16).toString('hex') + ext;
		cb(null, safeName);
	}
});

const upload = multer({
	storage,
	limits: { fileSize: maxUploadSizeInMb * 1024 * 1024 }
});

app.post('/upload', function (req, res) {
	upload.single('file')(req, res, function (err) {
		if (err) {
			const message = err.code === 'LIMIT_FILE_SIZE'
				? `File too large. Max size is ${maxUploadSizeInMb}MB.`
				: err.message;
			return res.status(400).json({ error: message });
		}

		if (!req.file) {
			return res.status(400).json({ error: 'No file uploaded.' });
		}

		res.json({
			url: `/uploads/${req.file.filename}`,
			name: req.file.originalname,
			type: req.file.mimetype,
			size: req.file.size
		});
	});
});

const port = process.argv[2] || 8090;
const http = require("http").Server(app);

const maxHttpBufferSizeInMb = parseInt(process.env.MAX_HTTP_BUFFER_SIZE_MB || '1');
const io = require("socket.io")(http, {
	maxHttpBufferSize: maxHttpBufferSizeInMb * 1024 * 1024,
});

// How many recent messages are replayed to a user on login/reconnect.
// This no longer limits how much is stored - full history is persisted to disk
// regardless of this value. Override in environment.
let cache_size = parseInt(process.env.CACHE_SIZE ?? '0');

// ----------------------------------------------------------------------
// Persistent message history (SQLite)
// ----------------------------------------------------------------------
const dbPath = process.env.DB_PATH || path.join(__dirname, 'chat.db');
const db = new Database(dbPath);
db.pragma('journal_mode = WAL');

db.exec(`
	CREATE TABLE IF NOT EXISTS messages (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		msg_id TEXT UNIQUE NOT NULL,
		nick TEXT NOT NULL,
		text TEXT,
		attachment_url TEXT,
		attachment_name TEXT,
		attachment_type TEXT,
		attachment_size INTEGER,
		created_at INTEGER NOT NULL
	)
`);

const insertMessageStmt = db.prepare(`
	INSERT INTO messages (msg_id, nick, text, attachment_url, attachment_name, attachment_type, attachment_size, created_at)
	VALUES (@msg_id, @nick, @text, @attachment_url, @attachment_name, @attachment_type, @attachment_size, @created_at)
`);

const recentMessagesStmt = db.prepare(`
	SELECT * FROM messages ORDER BY id DESC LIMIT ?
`);

// Resume the msg_id counter from where the DB left off, so restarts don't reuse ids.
let msg_id = 1;
{
	const row = db.prepare(`SELECT msg_id FROM messages ORDER BY id DESC LIMIT 1`).get();
	if (row && row.msg_id) {
		const n = parseInt(row.msg_id.replace('msg_', ''));
		if (!isNaN(n)) msg_id = n + 1;
	}
}

function toWireMessage(row) {
	const msg = {
		f: row.nick,
		m: row.text,
		id: row.msg_id
	};
	if (row.attachment_url) {
		msg.attachment = {
			url: row.attachment_url,
			name: row.attachment_name,
			type: row.attachment_type,
			size: row.attachment_size
		};
	}
	return msg;
}

function getRecentMessages(limit) {
	if (!limit || limit <= 0) return [];
	const rows = recentMessagesStmt.all(limit);
	return rows.reverse().map(toWireMessage);
}

http.listen(port, function(){
	console.log("Starting server on port %s", port);
});

const users = [];
io.sockets.on("connection", function(socket){
	console.log("New connection!");

	var nick = null;

	socket.on("login", function(data){
		// Security checks
		data.nick = data.nick.trim();

		// If is empty
		if(data.nick == ""){
			socket.emit("force-login", "Nick can't be empty.");
			nick = null;
			return;
		}

		// If is already in
		if(users.indexOf(data.nick) != -1){
			socket.emit("force-login", "This nick is already in chat.");
			nick = null;
			return;
		}

		// Save nick
		nick = data.nick;
		users.push(data.nick);

		console.log("User %s joined.", nick.replace(/(<([^>]+)>)/ig, ""));
		socket.join("main");

		// Tell everyone, that user joined
		io.to("main").emit("ue", {
			"nick": nick
		});

		// Tell this user who is already in
		socket.emit("start", {
			"users": users
		});

		// Send the recent message history (persisted on disk) to the new/reconnecting user
		console.log(`going to send history to ${nick}`)
		socket.emit("previous-msg", {
			"msgs": getRecentMessages(cache_size)
		});
	});

	socket.on("send-msg", function(data){
		// If is logged in
		if(nick == null){
			socket.emit("force-login", "You need to be logged in to send message.");
			return;
		}

		const text = (data.m || '').toString();
		const attachment = data.attachment;

		// Must have either text or an attachment to be a valid message
		if(text.trim() === '' && !attachment){
			return;
		}

		const msg = {
			"f": nick,
			"m": text,
			"id": "msg_" + (msg_id++)
		}

		if(attachment && attachment.url){
			msg.attachment = {
				url: attachment.url,
				name: attachment.name,
				type: attachment.type,
				size: attachment.size
			};
		}

		insertMessageStmt.run({
			msg_id: msg.id,
			nick: nick,
			text: msg.m,
			attachment_url: msg.attachment ? msg.attachment.url : null,
			attachment_name: msg.attachment ? msg.attachment.name : null,
			attachment_type: msg.attachment ? msg.attachment.type : null,
			attachment_size: msg.attachment ? msg.attachment.size : null,
			created_at: Date.now()
		});

		// Send everyone message
		io.to("main").emit("new-msg", msg);

		console.log("User %s sent message.", nick.replace(/(<([^>]+)>)/ig, ""));
	});

	socket.on("typing", function(typing){
		// Only logged in users
		if(nick != null){
			socket.broadcast.to("main").emit("typing", {
				status: typing,
				nick: nick
			});

			console.log("%s %s typing.", nick.replace(/(<([^>]+)>)/ig, ""), typing ? "is" : "is not");
		}
	});

	socket.on("disconnect", function(){
		console.log("Got disconnect!");

		if(nick != null){
			// Remove user from users
			users.splice(users.indexOf(nick), 1);

			// Tell everyone user left
			io.to("main").emit("ul", {
				"nick": nick
			});

			console.log("User %s left.", nick.replace(/(<([^>]+)>)/ig, ""));
			socket.leave("main");
			nick = null;
		}
	});
});
