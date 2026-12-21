'use strict';

const utils = require('@iobroker/adapter-core');
const http = require('node:http');
const https = require('node:https');
const { URL } = require('node:url');
const { WallboxBlazorClient, normalizeConnectorStatus } = require('./lib/wallbox');

const WALLBOX_CHANNEL = 'wallbox_control';
const VALID_MODES = ['eco', 'solar', 'full', 'smart'];
const MODE_LABELS = { eco: 'Eco', solar: 'Solar', full: 'Full', smart: 'Smart' };

/**
 * Map a reported mode label (e.g. "Solar", "Full", "Fast") to the control value.
 *
 * @param {string} label Reported mode label from deviceMessages or InfluxDB
 * @returns {string|null} Control value (`eco`/`solar`/`full`/`smart`) or null if unknown
 */
function modeLabelToControlValue(label) {
	if (!label) {
		return null;
	}
	const lower = String(label).trim().toLowerCase();
	if (lower === 'fast') {
		return 'full';
	}
	return VALID_MODES.includes(lower) ? lower : null;
}

class Enpal extends utils.Adapter {
	constructor(options) {
		super({
			...options,
			name: 'enpal',
		});
		this.on('ready', this.onReady.bind(this));
		this.on('stateChange', this.onStateChange.bind(this));
		this.on('unload', this.onUnload.bind(this));
		this.syncInterval = null;
		this.wallboxClient = null;
	}

	async ensureAdapterRootMeta() {
		const rootId = this.name;
		const titleLang = this.ioPack?.common?.titleLang || {};
		const metaObject = {
			type: 'meta',
			common: {
				name: titleLang[this.language] || titleLang.en || rootId,
				type: 'meta.folder',
			},
			native: {},
		};

		const existing = await this.getForeignObjectAsync(rootId);
		if (!existing) {
			await this.setForeignObjectAsync(rootId, metaObject);
		} else if (existing.type !== 'meta') {
			await this.extendForeignObjectAsync(rootId, {
				type: 'meta',
				common: metaObject.common,
			});
		}
	}

	async ensureInfoChannel() {
		await this.setObjectNotExistsAsync('info', {
			type: 'channel',
			common: {
				name: 'Information',
			},
			native: {},
		});
	}

	async onReady() {
		await this.ensureAdapterRootMeta();
		await this.ensureInfoChannel();

		const influxUrl = this.config.influx_url || 'http://localhost:8086';
		const influxToken = this.config.influx_token || '';
		const influxOrg = this.config.influx_org || '';
		const influxBucket = this.config.influx_bucket || '';
		const intervalS = this.config.interval_s || 60;

		await this.setState('info.connection', false, true);

		if (!influxToken || !influxOrg || !influxBucket) {
			this.log.error('InfluxDB configuration incomplete. Please configure URL, token, org ID and bucket.');
			return;
		}

		if (this.config.wallbox_enabled) {
			await this._initWallbox();
		}

		const fluxQuery = `from(bucket: "${influxBucket}")\n  |> range(start: -24h)\n  |> last()`;

		const sync = async () => {
			const rows = await this.syncInfluxToIoBroker(influxUrl, influxToken, influxOrg, fluxQuery);
			if (this.wallboxClient) {
				if (rows) {
					await this._syncWallboxStatus(rows);
				}
				await this._pollWallboxStatus();
			}
		};

		await sync();
		this.syncInterval = this.setInterval(sync, intervalS * 1000);
	}

	async _initWallbox() {
		// Derive Enpal Box URL from the InfluxDB URL (same host, default port 80)
		let enpalUrl;
		try {
			const influxParsed = new URL(this.config.influx_url || 'http://localhost:8086');
			enpalUrl = `${influxParsed.protocol}//${influxParsed.hostname}`;
		} catch {
			this.log.warn('Wallbox control: could not derive Enpal Box URL from InfluxDB URL. Skipping.');
			return;
		}

		this.log.info(`Wallbox control enabled. Enpal Box URL: ${enpalUrl}`);
		this.wallboxClient = new WallboxBlazorClient(enpalUrl, this.log, this);

		await this._createWallboxStates();
		this.subscribeStates(`${WALLBOX_CHANNEL}.*`);
	}

	async _createWallboxStates() {
		await this.setObjectNotExistsAsync(WALLBOX_CHANNEL, {
			type: 'channel',
			common: { name: 'Wallbox Control' },
			native: {},
		});

		const statesDef = [
			{
				id: 'start',
				common: {
					name: 'Start charging',
					type: 'boolean',
					role: 'button',
					read: false,
					write: true,
					def: false,
				},
			},
			{
				id: 'stop',
				common: {
					name: 'Stop charging',
					type: 'boolean',
					role: 'button',
					read: false,
					write: true,
					def: false,
				},
			},
			{
				id: 'mode',
				common: {
					name: 'Set charging mode',
					type: 'string',
					role: 'value',
					read: true,
					write: true,
					def: '',
					states: { eco: 'Eco', solar: 'Solar', full: 'Full', smart: 'Smart' },
				},
			},
			{
				id: 'currentMode',
				common: {
					name: 'Current charging mode',
					type: 'string',
					role: 'text',
					read: true,
					write: false,
					def: '',
				},
			},
			{
				id: 'connectorStatus',
				common: {
					name: 'Connector status',
					type: 'string',
					role: 'text',
					read: true,
					write: false,
					def: '',
					states: {
						Available: 'Available',
						Preparing: 'Preparing',
						Charging: 'Charging',
						SuspendedEV: 'Suspended EV',
						SuspendedEVSE: 'Suspended EVSE',
						Finishing: 'Finishing',
						Reserved: 'Reserved',
						Unavailable: 'Unavailable',
						Faulted: 'Faulted',
						Connected: 'Connected',
					},
				},
			},
			{
				id: 'automaticChargeStatus',
				common: {
					name: 'Automatic charge on plug-in',
					type: 'string',
					role: 'text',
					read: true,
					write: false,
					def: '',
					states: { Off: 'Off', On: 'On' },
				},
			},
		];

		for (const { id, common } of statesDef) {
			await this.setObjectNotExistsAsync(`${WALLBOX_CHANNEL}.${id}`, {
				type: 'state',
				common,
				native: {},
			});
		}
	}

	async _syncWallboxStatus(rows) {
		if (!rows || !rows.length) {
			return;
		}
		const sanitize = s => s.replace(/[^a-zA-Z0-9_-]/g, '_');

		// Read current charge mode from InfluxDB rows (field: Mode.Charge.Connector.*)
		// Note: mode is not always stored in InfluxDB — may remain empty if not available
		const modeRow = rows.find(r => sanitize(r.field).match(/^Mode_Charge_Connector/i));
		if (modeRow) {
			const raw = String(modeRow.value);
			const MODE_NORMALIZE = { fast: 'Full' };
			const normalized =
				MODE_NORMALIZE[raw.toLowerCase()] || raw.charAt(0).toUpperCase() + raw.slice(1).toLowerCase();
			await this.setStateAsync(`${WALLBOX_CHANNEL}.currentMode`, { val: normalized, ack: true });
			const controlMode = modeLabelToControlValue(normalized);
			if (controlMode) {
				await this.setStateAsync(`${WALLBOX_CHANNEL}.mode`, { val: controlMode, ack: true });
			}
			this.log.debug(`Wallbox currentMode from InfluxDB: ${normalized}`);
		}

		// Connector status from InfluxDB (Status.Wallbox.Connector.* or Status.Charge.Connector.*)
		const statusRow = rows.find(r => sanitize(r.field).match(/^Status_(Wallbox_|Charge_)?Connector/i));
		if (statusRow) {
			const normalized = normalizeConnectorStatus(String(statusRow.value));
			if (normalized) {
				await this.setStateAsync(`${WALLBOX_CHANNEL}.connectorStatus`, { val: normalized, ack: true });
				this.log.debug(`Wallbox connectorStatus from InfluxDB: ${normalized}`);
			}
		}

		const autoChargeRow = rows.find(r =>
			sanitize(r.field).match(/^Wallbox_Settings_AutomaticChargeStatus_Connector/i),
		);
		if (autoChargeRow) {
			const raw = String(autoChargeRow.value).trim();
			const lower = raw.toLowerCase();
			const normalized =
				lower === 'on' || lower === 'off'
					? lower.charAt(0).toUpperCase() + lower.slice(1)
					: raw.charAt(0).toUpperCase() + raw.slice(1).toLowerCase();
			await this.setStateAsync(`${WALLBOX_CHANNEL}.automaticChargeStatus`, { val: normalized, ack: true });
			this.log.debug(`Wallbox automaticChargeStatus from InfluxDB: ${normalized}`);
		}
	}

	async _pollWallboxStatus() {
		if (!this.wallboxClient) {
			return;
		}
		try {
			// Authoritative on Enpal boxes: /deviceMessages (Mode.Charge.Connector.1)
			await this.wallboxClient.fetchDeviceMessagesStatus();
			if (!this.wallboxClient.mode) {
				await this.wallboxClient.fetchStatus();
			}
			await this._applyWallboxReadings({
				mode: this.wallboxClient.mode,
				status: this.wallboxClient.status,
				automaticChargeStatus: this.wallboxClient.automaticChargeStatus,
			});
		} catch (err) {
			this.log.debug(`Wallbox status poll failed: ${err.message}`);
		}
	}

	async _applyWallboxReadings({ mode, status, automaticChargeStatus }) {
		if (mode) {
			await this.setStateAsync(`${WALLBOX_CHANNEL}.currentMode`, { val: mode, ack: true });
			// Keep the writable control state in sync (e.g. mode changed via Enpal app)
			const controlMode = modeLabelToControlValue(mode);
			if (controlMode) {
				await this.setStateAsync(`${WALLBOX_CHANNEL}.mode`, { val: controlMode, ack: true });
			}
		}
		if (status) {
			await this.setStateAsync(`${WALLBOX_CHANNEL}.connectorStatus`, { val: status, ack: true });
			this.log.debug(`Wallbox connectorStatus: ${status}`);
		}
		if (automaticChargeStatus) {
			await this.setStateAsync(`${WALLBOX_CHANNEL}.automaticChargeStatus`, {
				val: automaticChargeStatus,
				ack: true,
			});
			this.log.debug(`Wallbox automaticChargeStatus: ${automaticChargeStatus}`);
		}
	}

	async onStateChange(id, state) {
		if (!state || state.ack) {
			return;
		}
		if (!this.wallboxClient) {
			return;
		}

		const localId = id.replace(`${this.namespace}.`, '');
		if (!localId.startsWith(`${WALLBOX_CHANNEL}.`)) {
			return;
		}

		const stateKey = localId.slice(WALLBOX_CHANNEL.length + 1);

		try {
			if (stateKey === 'start' && state.val === true) {
				this.log.info('Wallbox: starting charge');
				await this.wallboxClient.start();
				await this.setState(`${WALLBOX_CHANNEL}.start`, { val: false, ack: true });
				await this.delay(1000);
				await this._pollWallboxStatus();
			} else if (stateKey === 'stop' && state.val === true) {
				this.log.info('Wallbox: stopping charge');
				await this.wallboxClient.stop();
				await this.setState(`${WALLBOX_CHANNEL}.stop`, { val: false, ack: true });
				await this.delay(1000);
				await this._pollWallboxStatus();
			} else if (stateKey === 'mode') {
				const mode = String(state.val).toLowerCase();
				if (!VALID_MODES.includes(mode)) {
					this.log.warn(`Wallbox: invalid mode "${state.val}". Allowed: ${VALID_MODES.join(', ')}`);
					return;
				}
				this.log.info(`Wallbox: setting mode to ${mode}`);
				await this.wallboxClient.setMode(mode);
				await this.delay(1500);
				await this.wallboxClient.fetchDeviceMessagesStatus();
				await this._applyWallboxReadings({
					mode: this.wallboxClient.mode || MODE_LABELS[mode],
					status: this.wallboxClient.status,
					automaticChargeStatus: this.wallboxClient.automaticChargeStatus,
				});
				await this.setState(`${WALLBOX_CHANNEL}.mode`, { val: mode, ack: true });
			}
		} catch (err) {
			this.log.error(`Wallbox control failed: ${err.message}`);
		}
	}

	onUnload(callback) {
		try {
			if (this.syncInterval) {
				this.clearInterval(this.syncInterval);
				this.syncInterval = null;
			}
			if (this.wallboxClient) {
				this.wallboxClient.close();
				this.wallboxClient = null;
			}
			callback();
		} catch (error) {
			this.log.error(`Error during unload: ${error.message}`);
			callback();
		}
	}

	queryInflux(influxUrl, influxToken, influxOrg, fluxQuery) {
		return new Promise((resolve, reject) => {
			let parsed;
			try {
				parsed = new URL(influxUrl);
			} catch {
				return reject(new Error(`Invalid InfluxDB URL: ${influxUrl}`));
			}

			const lib = parsed.protocol === 'https:' ? https : http;
			const options = {
				hostname: parsed.hostname,
				port: parseInt(parsed.port) || (parsed.protocol === 'https:' ? 443 : 80),
				path: `/api/v2/query?org=${encodeURIComponent(influxOrg)}`,
				method: 'POST',
				headers: {
					Authorization: `Token ${influxToken}`,
					'Content-Type': 'application/vnd.flux',
					Accept: 'application/csv',
				},
			};

			const req = lib.request(options, res => {
				let data = '';
				res.on('data', chunk => {
					data += chunk;
				});
				res.on('end', () => {
					if (res.statusCode !== 200) {
						return reject(new Error(`InfluxDB HTTP error ${res.statusCode}: ${data}`));
					}
					this.log.debug(`InfluxDB RAW (first 500 chars): ${data.substring(0, 500)}`);
					resolve(this.parseCsv(data));
				});
			});

			req.on('error', reject);
			req.end(fluxQuery.trim());
		});
	}

	parseCsv(csv) {
		const lines = csv.split('\n').filter(l => l.trim() !== '' && !l.startsWith('#'));
		if (lines.length < 2) {
			return [];
		}

		const headers = lines[0].split(',');
		const results = [];

		for (let i = 1; i < lines.length; i++) {
			const cols = lines[i].split(',');
			if (cols.length < headers.length) {
				continue;
			}

			const row = {};
			headers.forEach((h, idx) => {
				row[h.trim()] = (cols[idx] || '').trim();
			});

			if (!row['_field'] || row['_value'] === undefined) {
				continue;
			}

			results.push({
				measurement: row['_measurement'] || 'unknown',
				field: row['_field'],
				value: isNaN(Number(row['_value'])) ? row['_value'] : Number(row['_value']),
				unit: row['_unit'] || row['unit'] || '',
				tag_device: row['device'] || row['name'] || '',
			});
		}

		return results;
	}

	async ensureParentChannels(id) {
		const parts = id.split('.');
		for (let i = 1; i < parts.length; i++) {
			const channelId = parts.slice(0, i).join('.');
			const obj = await this.getObjectAsync(channelId);
			if (!obj) {
				await this.setObjectNotExistsAsync(channelId, {
					type: 'channel',
					common: { name: parts[i - 1] },
					native: {},
				});
			}
		}
	}

	async createOrUpdateState(id, value, unit) {
		await this.ensureParentChannels(id);
		const type = typeof value === 'number' ? 'number' : 'string';

		// Normalize unit: convert "Percent" to "%", hide "None"
		let displayUnit = '';
		if (unit && unit !== 'None') {
			displayUnit = unit === 'Percent' ? '%' : unit;
		}

		await this.setObjectNotExistsAsync(id, {
			type: 'state',
			common: {
				name: id.split('.').pop(),
				type,
				role: type === 'number' ? 'value' : 'text',
				unit: displayUnit,
				read: true,
				write: false,
			},
			native: {},
		});
		await this.setStateAsync(id, { val: value, ack: true });
	}

	async syncInfluxToIoBroker(influxUrl, influxToken, influxOrg, fluxQuery) {
		this.log.debug('InfluxDB sync started...');

		let rows;
		try {
			rows = await this.queryInflux(influxUrl, influxToken, influxOrg, fluxQuery);
		} catch (e) {
			this.log.error(`InfluxDB query failed: ${e.message}`);
			await this.setState('info.connection', false, true);
			return;
		}

		if (!rows.length) {
			this.log.warn('InfluxDB: No records returned.');
			await this.setState('info.connection', false, true);
			return;
		}

		await this.setState('info.connection', true, true);

		for (const row of rows) {
			const sanitize = s => s.replace(/[^a-zA-Z0-9_-]/g, '_');
			const nameParts = [sanitize(row.measurement)];
			if (row.tag_device) {
				nameParts.push(sanitize(row.tag_device));
			}
			nameParts.push(sanitize(row.field));

			const dpId = nameParts.join('.');
			await this.createOrUpdateState(dpId, row.value, row.unit);
			this.log.debug(`Updated: ${dpId} = ${row.value} ${row.unit}`);
		}

		if (this.config.show_sync_info) {
			this.log.info(`InfluxDB sync completed. ${rows.length} data points updated.`);
		}
		return rows;
	}
}

if (require.main !== module) {
	module.exports = options => new Enpal(options);
} else {
	new Enpal();
}
