package com.github.ibm.mapepire.requests;

import java.sql.DatabaseMetaData;
import java.util.List;

import com.github.ibm.mapepire.DataStreamProcessor;
import com.github.ibm.mapepire.SystemConnection;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

/**
 * The {@code catalog} request: read the database's catalog through {@link DatabaseMetaData}, which every JDBC driver
 * implements. The {@code kind} field picks what to read:
 * <ul>
 * <li>{@code schemas}: {@code getSchemas(catalog, schema)}</li>
 * <li>{@code catalogs}: {@code getCatalogs()}, which takes no filter</li>
 * <li>{@code tables}: {@code getTables(catalog, schema, table, types)}</li>
 * <li>{@code columns}: {@code getColumns(catalog, schema, table, column)}</li>
 * <li>{@code primary_keys}: {@code getPrimaryKeys(catalog, schema, table)}, which needs {@code table}</li>
 * <li>{@code foreign_keys}: {@code getImportedKeys(catalog, schema, table)}, which needs {@code table}</li>
 * </ul>
 * In {@code schemas}, {@code tables} and {@code columns} the names are JDBC search patterns ({@code %} and
 * {@code _}). The reply has the same shape as an {@code sql} reply, with the driver's column names (such as
 * {@code TABLE_SCHEM} and {@code COLUMN_NAME}), and more rows can be fetched with {@code sqlmore}.
 */
public class GetCatalog extends BlockRetrievableRequest {

    public GetCatalog(final DataStreamProcessor _io, final SystemConnection _conn, final JsonObject _reqObj) {
        super(_io, _conn, _reqObj);
    }

    @Override
    protected void go() throws Exception {
        final String kind = getString("kind");
        final String catalog = getString("catalog");
        final String schema = getString("schema");
        final String table = getString("table");
        final DatabaseMetaData md = getSystemConnection().getJdbcConnection().getMetaData();
        if (null == kind) {
            throw new IllegalArgumentException("A catalog request needs a 'kind'");
        }
        switch (kind) {
            case "schemas":
                m_rs = md.getSchemas(catalog, schema);
                break;
            case "catalogs":
                m_rs = md.getCatalogs();
                break;
            case "tables":
                m_rs = md.getTables(catalog, schema, table, getTypes());
                break;
            case "columns":
                m_rs = md.getColumns(catalog, schema, table, getString("column"));
                break;
            case "primary_keys":
                m_rs = md.getPrimaryKeys(catalog, schema, requireTable(table, kind));
                break;
            case "foreign_keys":
                m_rs = md.getImportedKeys(catalog, schema, requireTable(table, kind));
                break;
            default:
                throw new IllegalArgumentException("Unknown catalog kind '" + kind + "'; expected schemas, catalogs, tables, columns, primary_keys or foreign_keys");
        }
        addReplyData("metadata", getResultMetaDataForResponse());
        final List<Object> data = getNextDataBlock(getRequestFieldInt("rows", 1000));
        addReplyData("data", data);
        addReplyData("is_done", isDone());
    }

    private static String requireTable(final String _table, final String _kind) {
        if (null == _table) {
            throw new IllegalArgumentException("A '" + _kind + "' catalog request needs a 'table'");
        }
        return _table;
    }

    private String getString(final String _key) {
        final JsonElement j = getRequestField(_key);
        return (null == j || j.isJsonNull()) ? null : j.getAsString();
    }

    private String[] getTypes() {
        final JsonElement j = getRequestField("types");
        if (null == j || j.isJsonNull()) {
            return null;
        }
        final JsonArray arr = j.getAsJsonArray();
        final String[] types = new String[arr.size()];
        for (int i = 0; i < types.length; ++i) {
            types[i] = arr.get(i).getAsString();
        }
        return types;
    }
}
