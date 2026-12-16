import betterSqlite3 from 'better-sqlite3';
import { IAdminForthDataSourceConnector, IAdminForthAndOrFilter, IAdminForthFilterCapabilities, AdminForthResource, AdminForthResourceColumn, AdminForthConfig, IAggregationRule, IGroupByRule, IGroupByDateTrunc, IGroupByField, AdminForthBaseConnector, compileSqlFilter, SqlDialect } from 'adminforth';
import { IAdminForthSort } from 'adminforth';
import dayjs from 'dayjs';
import { AdminForthDataTypes, AdminForthSortDirections } from 'adminforth';
import { dbLogger, afLogger, checkIfFieldIsInsideResourceColumns } from 'adminforth';

type AnyRow = Record<string, any>;

const quote = (name: string) => `"${name.replaceAll('"', '""')}"`;

const dialect: SqlDialect = {
  placeholder: () => '?',
  quoteIdentifier: quote,
  like: (field, pattern) => `${field} LIKE ${pattern} ESCAPE '\\'`,
  // SQLite's LOWER() folds only ASCII letters
  ilike: (field, pattern) => `unicode_lower(${field}) LIKE unicode_lower(${pattern}) ESCAPE '\\'`,
  // inside json_each(...) a bare column named value, key, type, path, ... would mean json_each's own column
  containsAny: (field, items) => `EXISTS (SELECT 1 FROM (SELECT ${field} AS arr) AS src, json_each(CASE WHEN json_valid(src.arr) THEN src.arr END) WHERE value IN (${items.join(', ')}))`,
};

class SQLiteConnector extends AdminForthBaseConnector implements IAdminForthDataSourceConnector {

  filterCapabilities: IAdminForthFilterCapabilities = { contract: 1, rightField: true, insecureRawSQL: true, arrayMembership: true };

  async setupClient(url: string): Promise<void> {
    this.client = betterSqlite3(url.replace('sqlite://', ''));
    this.client.function('unicode_lower', { deterministic: true }, (value: any) => value === null ? null : String(value).toLowerCase());
    this.client.aggregate('median', {
      start: (): number[] => [],
      step: (acc: number[], val: any) => {
        if (val != null) acc.push(Number(val));
      },
      result: (acc: number[]): number | null => {
        if (acc.length === 0) return null;
        const sorted = acc.slice().sort((a, b) => a - b);
        const mid = Math.floor(sorted.length / 2);
        return sorted.length % 2 === 0
          ? (sorted[mid - 1] + sorted[mid]) / 2
          : sorted[mid];
      },
    });
  }
  async getAllTables(): Promise<Array<string>> {
    const stmt = this.client.prepare(
      `SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%';`
    );
    const rows = stmt.all() as AnyRow[];
    return rows.map((row: AnyRow) => row.name);
  }
  async getAllColumnsInTable(tableName: string): Promise<Array<{ name: string; sampleValue?: any }>> {
    const stmt = this.client.prepare(`PRAGMA table_info(${quote(tableName)});`);
    const columns = stmt.all() as AnyRow[];
  
    const orderByField = columns.find((c: AnyRow) => ['created_at', 'id'].includes(c.name))?.name;
  
    let sampleRow: AnyRow = {};
    if (orderByField) {
      const rowStmt = this.client.prepare(`SELECT * FROM ${quote(tableName)} ORDER BY ${quote(orderByField)} DESC LIMIT 1`);
      sampleRow = rowStmt.get() || {};
    } else {
      const rowStmt = this.client.prepare(`SELECT * FROM ${quote(tableName)} LIMIT 1`);
      sampleRow = rowStmt.get() || {};
    }
  
    return columns.map((col: AnyRow) => ({
      name: col.name || '',
      sampleValue: sampleRow[col.name],
    }));
  }

  async isDatabaseEmpty(): Promise<boolean> {
    const stmt = this.client.prepare(`
      SELECT name
      FROM sqlite_schema
      WHERE type = 'table'
        AND name NOT LIKE 'sqlite_%'
      LIMIT 1
    `);
    return !stmt.get();
  }

    async hasSQLiteCascadeFk(resource: AdminForthResource, config: AdminForthConfig): Promise<boolean> {
      const cascadeColumn: any = resource.columns?.find(c => c.foreignResource?.onDelete === 'cascade');
      if (!cascadeColumn) return false;

      const parentResource = config.resources.find(r => r.resourceId === cascadeColumn.foreignResource.resourceId);
      if (!parentResource) return false;

      const fkStmt = this.client.prepare(`PRAGMA foreign_key_list(${quote(resource.table)})`);
      const fkRows = await fkStmt.all() as AnyRow[];
      const fkMap: { [colName: string]: boolean } = {};
      fkRows.forEach((fk: AnyRow) => { fkMap[fk.from] = fk.on_delete?.toUpperCase() === 'CASCADE'; });

      const hasCascadeOnTable = fkMap[cascadeColumn.name] || false;
      const isUploadPluginInstalled = resource.plugins?.some(p => p.className === "UploadPlugin");

      if (hasCascadeOnTable && isUploadPluginInstalled) {
          afLogger.warn(`Table "${resource.table}" has ON DELETE CASCADE and UploadPlugin installed, which may conflict with adminForth cascade deletion`);
      }

      return hasCascadeOnTable;
    }

    async discoverFields(resource: AdminForthResource, config: AdminForthConfig): Promise<{[key: string]: AdminForthResourceColumn}> {

        const tableName = resource.table;
        const stmt = this.client.prepare(`PRAGMA table_info(${quote(tableName)})`);
        const rows = await stmt.all() as AnyRow[];       
        await this.hasSQLiteCascadeFk(resource, config);
        const fieldTypes: Record<string, any> = {};
        rows.forEach((row: AnyRow) => {
          const field: any = {};
          const baseType = row.type.toLowerCase();
          if (baseType == 'int' || baseType == 'integer') {
            field.type = AdminForthDataTypes.INTEGER;
            field._underlineType = 'int';
          } else if (baseType.includes('varchar(')) {
            field.type = AdminForthDataTypes.STRING;
            field._underlineType = 'varchar';
            const length = baseType.match(/\d+/);
            field.maxLength = length ? parseInt(length[0]) : null;
          } else if (baseType == 'text') {
            field.type = AdminForthDataTypes.TEXT;
            field._underlineType = 'text';
          } else if (baseType.includes('decimal(')) {
            field.type = AdminForthDataTypes.DECIMAL;
            field._underlineType = 'decimal';
            const [precision, scale] = baseType.match(/\d+/g);
            field.precision = parseInt(precision);
            field.scale = parseInt(scale);
          } else if (baseType == 'json' || baseType == 'jsonb') {
            field.type = AdminForthDataTypes.JSON;
            field._underlineType = baseType;
          } else if (baseType === 'decimal') {
            field.type = AdminForthDataTypes.DECIMAL;
            field._underlineType = 'decimal';
            field.precision = 10;
            field.scale = 2;
          } else if (baseType == 'real') {
            field.type = AdminForthDataTypes.FLOAT; //8-byte IEEE floating point number. It
            field._underlineType = 'real';
          } else if (baseType == 'timestamp') {
            field.type = AdminForthDataTypes.DATETIME;
            field._underlineType = 'timestamp';
          } else if (baseType == 'boolean') {
            field.type = AdminForthDataTypes.BOOLEAN;
            field._underlineType = 'boolean';
          } else if (baseType == 'datetime') {
            field.type = AdminForthDataTypes.DATETIME;
            field._underlineType = 'datetime';
          } else {
            field.type = 'unknown'
          }
          field._baseTypeDebug = baseType;
          field.required = row.notnull == 1;
          field.primaryKey = row.pk == 1;

          field.default = row.dflt_value;
          fieldTypes[row.name] = field
        });
        return fieldTypes;
    }

    getFieldValue(field: AdminForthResourceColumn, value: any): any {
      if (field.type == AdminForthDataTypes.DATETIME) {
        if (!value) {
          return null;
        }
        if (field._underlineType == 'timestamp' || field._underlineType == 'int') {
          return dayjs.unix(+value).toISOString();
        } else if (field._underlineType == 'varchar') {
          return dayjs(value).toISOString();
        } else if (field._underlineType == 'datetime') {
          return dayjs(value).toISOString();
        } else {
          throw new Error(`AdminForth does not support row type: ${field._underlineType} for timestamps, use VARCHAR (with iso strings) or TIMESTAMP/INT (with unix timestamps). Issue in field "${field.name}"`);
        }

      } else if (field.type == AdminForthDataTypes.DATE) {
        if (!value) {
          return null;
        }
        return dayjs(value).toISOString().split('T')[0];

      } else if (field.type == AdminForthDataTypes.BOOLEAN) {
        return value === null ? null : !!value;
      } else if (field.type == AdminForthDataTypes.JSON) {
        if (typeof value === 'string') {
          try {
            return JSON.parse(value);
          } catch (e: any) {
            return {'error': `Failed to parse JSON: ${e.message}`}
          }
        }
      }
      return value;
    }

    setFieldValue(field: AdminForthResourceColumn, value: any): any {
      if (field.type == AdminForthDataTypes.DATETIME) {
        if (!value) {
          return null;
        }
        if (field._underlineType == 'timestamp' || field._underlineType == 'int') {
          // value is iso string now, convert to unix timestamp
          return dayjs(value).unix();
        } else if (field._underlineType == 'varchar') {
          // value is iso string now, convert to unix timestamp
          return dayjs(value).toISOString();
        } else {
          return value;
        }
              }
      else if (field.isArray?.enabled) {
        if (value === null || value === undefined) {
            return null;
        }
        return JSON.stringify(value);
      } else if (field.type == AdminForthDataTypes.BOOLEAN) {
        // SQLite does not have a native boolean type, so we store booleans as integers
        // valid only for sqlite
        return value === null ? null : (value ? 1 : 0);
      } else if (field.type == AdminForthDataTypes.JSON) {
        if (value === null || value === undefined) {
          return null;
        }
        return typeof value === 'string' ? value : JSON.stringify(value);
      }

      return value;
    }

    SortDirectionsMap = {
      [AdminForthSortDirections.asc]: 'ASC',
      [AdminForthSortDirections.desc]: 'DESC',
    };
  
    // better-sqlite3 can't bind booleans; JSON true/false read through json_each are 1/0
    private compileWhere(filters: IAdminForthAndOrFilter, resource: AdminForthResource) {
      const { sql, params } = compileSqlFilter(filters, resource, dialect);
      return { where: sql, filterValues: params.map((value) => typeof value === 'boolean' ? Number(value) : value) };
    }

    private _dateGroupKey(rawValue: any, underlineType: string, truncation: string, timezone: string): string {
      const date = (underlineType === 'timestamp' || underlineType === 'int')
        ? new Date(Number(rawValue) * 1000)
        : new Date(rawValue);

      const fmt = (opts: Intl.DateTimeFormatOptions) =>
        new Intl.DateTimeFormat('en', { timeZone: timezone, ...opts }).formatToParts(date);

      const get = (parts: Intl.DateTimeFormatPart[], type: string) =>
        parts.find(p => p.type === type)?.value ?? '';

      const dateParts = fmt({ year: 'numeric', month: '2-digit', day: '2-digit', weekday: 'short' });
      const year  = get(dateParts, 'year');
      const month = get(dateParts, 'month');
      const day   = get(dateParts, 'day');
      const dateStr = `${year}-${month}-${day}`;

      switch (truncation) {
        case 'day': return dateStr;
        case 'week': {
          const dowMap: Record<string, number> = { Sun: 0, Mon: 1, Tue: 2, Wed: 3, Thu: 4, Fri: 5, Sat: 6 };
          const dow = dowMap[get(dateParts, 'weekday')] ?? 0;
          const daysBack = dow === 0 ? 6 : dow - 1; // rewind to Monday (ISO)
          const [y, m, d] = dateStr.split('-').map(Number);
          return new Date(Date.UTC(y, m - 1, d - daysBack)).toISOString().split('T')[0];
        }
        case 'month': return `${year}-${month}-01`;
        case 'year':  return `${year}-01-01`;
        default:      return dateStr;
      }
    }

    async getAggregateWithOriginalTypes({ resource, filters, aggregations, groupBy }: {
      resource: AdminForthResource,
      filters: IAdminForthAndOrFilter,
      aggregations: { [alias: string]: IAggregationRule },
      groupBy?: IGroupByRule | IGroupByRule[],
    }): Promise<Array<{ group?: string, [key: string]: any }>> {
      const tableName = quote(resource.table);
      const { where, filterValues } = this.compileWhere(filters, resource);
      const groupByRules = this.normalizeGroupByRules(groupBy);

      if (groupByRules.every(g => g.type === 'field')) {
        const selectParts: string[] = [];
        const groupExprs: string[] = [];

        for (const [index, groupByRule] of groupByRules.entries()) {
          const g = groupByRule as IGroupByField;
          const groupExpr = quote(g.field);
          groupExprs.push(groupExpr);
          selectParts.push(`${groupExpr} AS ${quote(this.getGroupByResultAlias(groupByRule, index, groupByRules.length))}`);
        }

        for (const [alias, rule] of Object.entries(aggregations)) {
          switch (rule.operation) {
            case 'sum':    selectParts.push(`SUM(${quote(rule.field!)}) AS ${quote(alias)}`); break;
            case 'count':  selectParts.push(`COUNT(*) AS ${quote(alias)}`); break;
            case 'count_distinct': selectParts.push(`COUNT(DISTINCT ${quote(rule.field!)}) AS ${quote(alias)}`); break;
            case 'avg':    selectParts.push(`AVG(${quote(rule.field!)}) AS ${quote(alias)}`); break;
            case 'min':    selectParts.push(`MIN(${quote(rule.field!)}) AS ${quote(alias)}`); break;
            case 'max':    selectParts.push(`MAX(${quote(rule.field!)}) AS ${quote(alias)}`); break;
            case 'median': selectParts.push(`median(${quote(rule.field!)}) AS ${quote(alias)}`); break;
          }
        }

        let query = `SELECT ${selectParts.join(', ')} FROM ${tableName} WHERE ${where}`;
        if (groupExprs.length) query += ` GROUP BY ${groupExprs.join(', ')} ORDER BY ${groupExprs.join(', ')} ASC`;
        dbLogger.trace(`🪲📜 SQLITE AGG Q: ${query}, params: ${JSON.stringify(filterValues)}`);
        return this.client.prepare(query).all([...filterValues]);
      }

      const neededFields = new Set<string>();
      for (const groupByRule of groupByRules) neededFields.add(groupByRule.field);
      for (const rule of Object.values(aggregations)) {
        if (rule.field) neededFields.add(rule.field);
      }
      const selectCols = [...neededFields].map(quote).join(', ');
      const rawQuery = `SELECT ${selectCols} FROM ${tableName} WHERE ${where}`;
      dbLogger.trace(`🪲📜 SQLITE AGG RAW Q: ${rawQuery}, params: ${JSON.stringify(filterValues)}`);
      const rawRows: any[] = this.client.prepare(rawQuery).all([...filterValues]);

      const groups = new Map<string, any[]>();
      const groupValues = new Map<string, Record<string, any>>();
      for (const row of rawRows) {
        const values: Record<string, any> = {};
        for (const [index, groupByRule] of groupByRules.entries()) {
          const alias = this.getGroupByResultAlias(groupByRule, index, groupByRules.length);
          if (groupByRule.type === 'date_trunc') {
            const g = groupByRule as IGroupByDateTrunc;
            const col = resource.dataSourceColumns.find(c => c.name === g.field);
            values[alias] = this._dateGroupKey(row[g.field], col?._underlineType ?? 'varchar', g.truncation, g.timezone ?? 'UTC');
          } else {
            values[alias] = row[(groupByRule as IGroupByField).field];
          }
        }
        const key = JSON.stringify(values);
        if (!groups.has(key)) groups.set(key, []);
        if (!groupValues.has(key)) groupValues.set(key, values);
        groups.get(key)!.push(row);
      }

      const results: Array<{ [key: string]: any }> = [];
      for (const [groupKey, rows] of groups) {
        const result: { [key: string]: any } = { ...groupValues.get(groupKey) };
        for (const [alias, rule] of Object.entries(aggregations)) {
          const values = rule.field ? rows.map(r => r[rule.field!]).filter(v => v !== null && v !== undefined) : [];
          const nums = values.map(v => Number(v));
          switch (rule.operation) {
            case 'count':  result[alias] = rows.length; break;
            case 'count_distinct': result[alias] = new Set(values).size; break;
            case 'sum':    result[alias] = nums.reduce((s, v) => s + v, 0); break;
            case 'avg':    result[alias] = nums.reduce((s, x) => s + x, 0) / nums.length; break;
            case 'min':    result[alias] = Math.min(...nums); break;
            case 'max':    result[alias] = Math.max(...nums); break;
            case 'median': {
              const sorted = nums.slice().sort((a, b) => a - b);
              const mid = Math.floor(sorted.length / 2);
              result[alias] = sorted.length % 2 === 0
                ? (sorted[mid - 1] + sorted[mid]) / 2
                : sorted[mid];
              break;
            }
          }
        }
        results.push(result);
      }

      const sortAliases = groupByRules.map((rule, index) => this.getGroupByResultAlias(rule, index, groupByRules.length));
      return results.sort((a, b) => sortAliases.map(alias => String(a[alias]).localeCompare(String(b[alias]))).find(result => result !== 0) ?? 0);
    }

    async getDataWithOriginalTypes({ resource, limit, offset, sort, filters, columns }: {
      resource: AdminForthResource,
      limit: number,
      offset: number,
      sort: IAdminForthSort[],
      filters: IAdminForthAndOrFilter,
      columns?: AdminForthResourceColumn[],
    }): Promise<any[]> {
      const selectedColumns = (columns ?? resource.dataSourceColumns).map((col: AdminForthResourceColumn) => quote(col.name)).join(', ');
      const tableName = quote(resource.table);

      const { where, filterValues } = this.compileWhere(filters, resource);

      if (sort.some(s => !checkIfFieldIsInsideResourceColumns(s.field, resource))) {
        throw new Error(`Invalid sort field: ${sort.find(s => !checkIfFieldIsInsideResourceColumns(s.field, resource))?.field}`);
      }

      const orderBy = sort.length ? `ORDER BY ${sort.map((s: IAdminForthSort) => `${quote(s.field)} ${this.SortDirectionsMap[s.direction]}`).join(', ')}` : '';
      
      const q = `SELECT ${selectedColumns} FROM ${tableName} WHERE ${where} ${orderBy} LIMIT ? OFFSET ?`;
      const stmt = this.client.prepare(q);
      const d = [...filterValues, limit, offset];

      dbLogger.trace(`🪲📜 SQLITE Q: ${q}, params: ${JSON.stringify(d)}`);
      const rows = await stmt.all(d);

      return rows.map((row: AnyRow) => {
        const newRow: AnyRow = {};
        for (const [key, value] of Object.entries(row)) {
          newRow[key] = value;
        }
        return newRow;
      })
    }

    async getCount({ resource, filters }: { resource: AdminForthResource, filters?: IAdminForthAndOrFilter }) {
      let normalizedFilters = filters;

      if (filters) {
      // validate and normalize in case this method is called from dataAPI
        const filterValidation = this.validateAndNormalizeFilters(filters, resource);
        if (!filterValidation.ok) {
          throw new Error(filterValidation.error);
        }
        normalizedFilters = filterValidation.normalizedFilters as IAdminForthAndOrFilter;
      }
      const { where, filterValues } = this.compileWhere(normalizedFilters as IAdminForthAndOrFilter, resource);
      const q = `SELECT COUNT(*) FROM ${quote(resource.table)} WHERE ${where}`;
      dbLogger.trace(`🪲📜 SQLITE Q: ${q}, params: ${JSON.stringify(filterValues)}`);
      const totalStmt = this.client.prepare(q);
      return +totalStmt.get([...filterValues])['COUNT(*)'];
    }

    async getMinMaxForColumnsWithOriginalTypes({ resource, columns }: { resource: AdminForthResource, columns: AdminForthResourceColumn[] }): Promise<{ [key: string]: { min: any, max: any } }> {
      const tableName = quote(resource.table);
      const result: { [key: string]: { min: any, max: any } } = {};
      await Promise.all(columns.map(async (col) => {
        const stmt = await this.client.prepare(`SELECT MIN(${quote(col.name)}) as min, MAX(${quote(col.name)}) as max FROM ${tableName}`);
        const { min, max } = stmt.get();
        result[col.name] = {
          min, max,
        };
      }))
      return result;
    }

    async createRecordOriginalValues({ resource, record }: { resource: AdminForthResource, record: any }): Promise<string> {
      const tableName = resource.table;
      const columns = Object.keys(record);

      const knownColumns = new Set(resource.dataSourceColumns.map((col: AdminForthResourceColumn) => col.name));
      const unknownColumn = columns.find((colName) => !knownColumns.has(colName));
      if (unknownColumn) {
        throw new Error(`Invalid column name: ${unknownColumn}`);
      }

      const placeholders = columns.map(() => '?').join(', ');
      const values = columns.map((colName) => record[colName]);
      const sql = `INSERT INTO ${quote(tableName)} (${columns.map(quote).join(', ')}) VALUES (${placeholders})`;
      const q = this.client.prepare(sql);
      dbLogger.trace(`🪲📜 SQLITE Q: ${sql}, values: ${JSON.stringify(values)}`);
      const ret = await q.run(values);
      return ret.lastInsertRowid;
    }

    // better-sqlite3 binds every JS number as REAL, so a record id 0 sent by an API client as a number is compared
    // with a TEXT primary key as '0.0' and matches nothing. Record ids are always bound as strings: SQLite casts
    // them back to numbers for numeric primary keys.
    getRecordByPrimaryKeyWithOriginalTypes(resource: AdminForthResource, id: string): Promise<any> {
      return super.getRecordByPrimaryKeyWithOriginalTypes(resource, String(id));
    }

    async updateRecordOriginalValues({ resource, recordId, newValues }: { resource: AdminForthResource, recordId: any, newValues: any }) {
      const columnsWithPlaceholders = Object.keys(newValues).map((col) => `${quote(col)} = ?`);
      const values = [...Object.values(newValues), String(recordId)];
      const q = `UPDATE ${quote(resource.table)} SET ${columnsWithPlaceholders} WHERE ${quote(this.getPrimaryKey(resource))} = ?`;
      dbLogger.trace(`🪲📜 SQLITE Q: ${q}, params: ${JSON.stringify(values)}`);
      const query = this.client.prepare(q);
      await query.run(values);
    }

    async deleteRecord({ resource, recordId }: { resource: AdminForthResource, recordId: any }): Promise<boolean> {
      const q = this.client.prepare(`DELETE FROM ${quote(resource.table)} WHERE ${quote(this.getPrimaryKey(resource))} = ?`);
      const res = await q.run(String(recordId));
      return res.changes > 0;
    }

    async deleteMany({ resource, recordIds }: { resource: AdminForthResource, recordIds: string[] }): Promise<number> {
      if (!recordIds || recordIds.length === 0) {
        return 0;
      }
      const placeholders = recordIds.map(() => '?').join(',');
      const q = this.client.prepare(`DELETE FROM ${quote(resource.table)} WHERE ${quote(this.getPrimaryKey(resource))} IN (${placeholders})`);
      dbLogger.trace(`🪲📜 SQLITE Q: ${q}, params: ${JSON.stringify(recordIds)}`);
      const res = await q.run(...recordIds.map(String));
      return res.changes ?? 0;
    }

    async close(): Promise<void> {
      this.client?.close();
    }
}

export default SQLiteConnector;
