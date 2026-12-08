package com.github.ibm.mapepire.requests;

import com.github.ibm.mapepire.ClientRequest;
import com.github.ibm.mapepire.DataStreamProcessor;
import com.github.ibm.mapepire.MapepireServer;
import com.github.ibm.mapepire.SystemConnection;
import com.github.ibm.mapepire.SystemConnection.ConnectionMethod;
import java.sql.SQLException;

import com.github.theprez.jcmdutils.StringUtils;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

public class Reconnect extends ClientRequest {

    /** System property naming the JDBC URL to connect to, for engines other than IBM i */
    public static final String PROP_JDBC_URL = "mapepire.jdbc.url";
    /** System property naming the JDBC driver class to load, if the driver does not register itself */
    public static final String PROP_JDBC_DRIVER = "mapepire.jdbc.driver";

    public Reconnect(final DataStreamProcessor _io, final SystemConnection _conn, final JsonObject _reqObj) {
        super(_io, _conn, _reqObj);
    }

    @Override
    protected void go() throws Exception {
        final JsonElement props = getRequestField("props");
        final JsonElement connectionType = getRequestField("technique");
        final JsonElement applicationName = getRequestField("application");
        
        ConnectionMethod technique = ConnectionMethod.getDefault();
        if (null != connectionType) {
            try {
                technique = ConnectionMethod.valueOf(connectionType.getAsString().toUpperCase());
            } catch (Exception e) {
                throw new RuntimeException("Invalid connection technique specified");
            }
        }
        
        String jdbcProps = null;
        if (null != props) {
            jdbcProps = props.getAsString();
        }
        
        String appName = null;
        if (null != applicationName) {
            appName = applicationName.getAsString();
        }
        
        final SystemConnection conn = getSystemConnection();
        conn.setJdbcTarget(getJdbcTarget());
        conn.setExactNumbers(getRequestFieldBoolean("exact_numbers", false));
        conn.reconnect(technique, jdbcProps, appName);
        // Fork addition. A hint to the driver that the connection only reads. Some drivers enforce it, many ignore it
        // and a few refuse it once connected, so it is best effort: the reply's read_only says whether the driver
        // took it, and a client must not rely on it alone.
        if (getRequestFieldBoolean("read_only", false)) {
            boolean readOnly;
            try {
                conn.getJdbcConnection().setReadOnly(true);
                readOnly = conn.getJdbcConnection().isReadOnly();
            } catch (final SQLException _e) {
                readOnly = false;
            }
            addReplyData("read_only", readOnly);
        }
        addReplyData("job", getSystemConnection().getJdbcJobName());
    }

    /**
     * Work out which database to connect to. A client may name a JDBC URL, driver class, user and password only in
     * single mode, where the client is the process that started the server. In daemon mode a remote client could
     * otherwise point the server at any host and make it load any class, so the URL and driver come only from the
     * {@code mapepire.jdbc.url} and {@code mapepire.jdbc.driver} system properties, and the credentials are the ones
     * the client authenticated with.
     *
     * @return the JDBC target, or {@code null} to connect to IBM i as the server always has
     */
    private SystemConnection.JdbcTarget getJdbcTarget() {
        final String clientUrl = getRequestFieldString("url");
        final String clientDriver = getRequestFieldString("driver");
        if (!MapepireServer.isSingleMode()) {
            if (null != clientUrl || null != clientDriver || null != getRequestField("user") || null != getRequestField("password")) {
                throw new RuntimeException("A JDBC URL, driver, user or password can only be given on connect in single mode");
            }
            final String url = System.getProperty(PROP_JDBC_URL);
            if (StringUtils.isEmpty(url)) {
                return null;
            }
            return getSystemConnection().newJdbcTargetWithClientCredentials(url, System.getProperty(PROP_JDBC_DRIVER));
        }
        final String url = null != clientUrl ? clientUrl : System.getProperty(PROP_JDBC_URL);
        if (StringUtils.isEmpty(url)) {
            return null;
        }
        final String driver = null != clientDriver ? clientDriver : System.getProperty(PROP_JDBC_DRIVER);
        final String user = null != getRequestField("user") ? getRequestFieldString("user") : System.getProperty("mapepire.debug.user");
        final String password = null != getRequestField("password") ? getRequestFieldString("password") : System.getProperty("mapepire.debug.pw");
        return new SystemConnection.JdbcTarget(url, driver, user, null == password ? null : password.toCharArray());
    }

    private String getRequestFieldString(final String _key) {
        final JsonElement j = getRequestField(_key);
        return (null == j || j.isJsonNull()) ? null : j.getAsString();
    }

    @Override
    public boolean isForcedSynchronous() {
        return true;
    }

}
