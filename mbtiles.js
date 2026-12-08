const Database = require("better-sqlite3");
const crypto = require("crypto");
const path = require("path");

function mbtiles(filename, fn) {
	var self = this;
	setImmediate(function() {
		try {
			self.db = new Database(filename, { fileMustExist: true });
			var tiles = self.db.prepare("SELECT type, sql FROM sqlite_master WHERE name = 'tiles'").get();
			if (!tiles) throw new Error("mbtiles has no tiles table");
			if (tiles.type === "table") {
				self.layout = "flat";
				self.update = self.db.prepare("UPDATE tiles SET tile_data = ? WHERE zoom_level = ? AND tile_column = ? AND tile_row = ?");
				self.write = self.db.transaction(function(data, z, x, y) {
					if (self.update.run(data, z, x, y).changes !== 1) throw new Error("Tile does not exist or is not unique");
				});
			} else if (tiles.type === "view" && /^create\s+view\s+(?:if\s+not\s+exists\s+)?["`[]?tiles["`\]]?\s+as\s+select\s+map\.zoom_level\s+as\s+zoom_level\s*,\s*map\.tile_column\s+as\s+tile_column\s*,\s*map\.tile_row\s+as\s+tile_row\s*,\s*images\.tile_data\s+as\s+tile_data\s+from\s+map\s+join\s+images\s+on\s+images\.tile_id\s*=\s*map\.tile_id\s*;?\s*$/i.test(tiles.sql)) {
				self.layout = "normalized";
				self.insert = self.db.prepare("INSERT OR IGNORE INTO images (tile_id, tile_data) VALUES (?, ?)");
				self.image = self.db.prepare("SELECT tile_data FROM images WHERE tile_id = ?");
				self.update = self.db.prepare("UPDATE map SET tile_id = ? WHERE zoom_level = ? AND tile_column = ? AND tile_row = ?");
				self.write = self.db.transaction(function(id, data, z, x, y) {
					self.insert.run(id, data);
					var image = self.image.get(id);
					if (!image || !Buffer.isBuffer(image.tile_data) || !image.tile_data.equals(data)) throw new Error("Tile data ID collision");
					if (self.update.run(id, z, x, y).changes !== 1) throw new Error("Tile does not exist or is not unique");
				});
			} else {
				throw new Error("unsupported writable mbtiles schema");
			}
			self.read = self.db.prepare("SELECT tile_data FROM tiles WHERE zoom_level = ? AND tile_column = ? AND tile_row = ?");
			self.filename = filename;
		} catch (err) {
			if (self.db) self.db.close();
			return fn(err);
		}
		fn(null, self);
	});
}

mbtiles.prototype.getInfo = function(fn) {
	var info;
	try {
		info = { id: path.basename(this.filename, path.extname(this.filename)), scheme: "xyz" };
		this.db.prepare("SELECT name, value FROM metadata").all().forEach(function(row) {
			if (row.name === "minzoom" || row.name === "maxzoom") info[row.name] = parseInt(row.value, 10);
			else if (row.name === "bounds") info.bounds = row.value.split(",").map(Number);
			else if (row.name !== "scheme") info[row.name] = row.value;
		});
		if (!Number.isFinite(info.minzoom) || !Number.isFinite(info.maxzoom)) {
			var zooms = this.db.prepare("SELECT MIN(zoom_level) AS minzoom, MAX(zoom_level) AS maxzoom FROM tiles").get();
			if (!Number.isFinite(info.minzoom)) info.minzoom = zooms.minzoom;
			if (!Number.isFinite(info.maxzoom)) info.maxzoom = zooms.maxzoom;
		}
		if (!Number.isInteger(info.minzoom) || !Number.isInteger(info.maxzoom)) throw new Error("mbtiles has no zoom levels");
		if (!info.bounds) {
			var extent = this.db.prepare("SELECT MIN(tile_column) AS minx, MAX(tile_column) AS maxx, MIN(tile_row) AS miny, MAX(tile_row) AS maxy FROM tiles WHERE zoom_level = ?").get(info.minzoom);
			if (extent.minx === null) throw new Error("mbtiles has no tiles at minimum zoom");
			var n = Math.pow(2, info.minzoom);
			function lon(x) { return x / n * 360 - 180; }
			function lat(y) { return Math.atan(Math.sinh(Math.PI * (2 * y / n - 1))) * 180 / Math.PI; }
			info.bounds = [lon(extent.minx), lat(extent.miny), lon(extent.maxx + 1), lat(extent.maxy + 1)];
		}
		if (info.bounds.length !== 4 || !info.bounds.every(Number.isFinite)) throw new Error("invalid mbtiles bounds");
	} catch (err) { return fn(err); }
	fn(null, info);
};

mbtiles.prototype.startWriting = function(fn) { fn(null); };
mbtiles.prototype.stopWriting = function(fn) { fn(null); };

mbtiles.prototype.getTile = function(z, x, y, fn) {
	var row;
	try {
		row = this.read.get(z, x, Math.pow(2, z) - 1 - y);
		if (!row) throw new Error("Tile does not exist");
		if (!Buffer.isBuffer(row.tile_data)) throw new Error("Tile is invalid");
	} catch (err) { return fn(err); }
	fn(null, row.tile_data);
};

mbtiles.prototype.putTile = function(z, x, y, data, fn) {
	try {
		y = Math.pow(2, z) - 1 - y;
		if (this.layout === "flat") {
			this.write(data, z, x, y);
		} else {
			var id = crypto.createHash("sha256").update(data).digest("hex");
			this.write(id, data, z, x, y);
		}
	} catch (err) { return fn(err); }
	fn(null);
};

mbtiles.prototype.close = function() { this.db.close(); };

module.exports = mbtiles;
