package com.github.ibm.mapepire.requests;

import java.sql.Connection;

import com.github.ibm.mapepire.ClientRequest;
import com.github.ibm.mapepire.DataStreamProcessor;
import com.github.ibm.mapepire.SystemConnection;
import com.google.gson.JsonObject;

/**
 * The {@code commit}, {@code rollback} and {@code setautocommit} requests. {@code setautocommit} takes a boolean
 * {@code autocommit} field. Every reply carries the connection's {@code autocommit} setting afterwards.
 * <p>
 * Like every request except {@code connect}, these run on their own thread, so a client must wait for the reply to
 * the statement it wants committed before it sends {@code commit}.
 */
public class TransactionControl extends ClientRequest {

    private final String m_type;

    public TransactionControl(final DataStreamProcessor _io, final SystemConnection _conn, final JsonObject _reqObj, final String _type) {
        super(_io, _conn, _reqObj);
        m_type = _type;
    }

    @Override
    protected void go() throws Exception {
        final Connection conn = getSystemConnection().getJdbcConnection();
        switch (m_type) {
            case "commit":
                conn.commit();
                break;
            case "rollback":
                conn.rollback();
                break;
            case "setautocommit":
                if (null == getRequestField("autocommit")) {
                    throw new IllegalArgumentException("A setautocommit request needs a boolean 'autocommit'");
                }
                conn.setAutoCommit(getRequestFieldBoolean("autocommit", true));
                break;
            default:
                throw new IllegalArgumentException("Unknown transaction request '" + m_type + "'");
        }
        addReplyData("autocommit", conn.getAutoCommit());
    }
}
