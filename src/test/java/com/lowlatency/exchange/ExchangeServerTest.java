package com.lowlatency.exchange;

import com.lowlatency.exchange.ExchangeServer.Options;
import com.lowlatency.exchange.net.BindAddresses;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The server's command line. Nothing here starts a server. */
class ExchangeServerTest {

    @Test
    void byDefaultOnlyProgramsOnThisMachineCanConnect() throws Exception {
        Options options = Options.parse(new String[0]);
        assertEquals(new Options(9000, Path.of("journal"), 8080, Path.of("ledger.db"), BindAddresses.loopback()), options);
        assertTrue(BindAddresses.localOnly(options.addresses()));
    }

    @Test
    void theArgumentsKeepTheirMeaningWithBindAnywhere() throws Exception {
        Options options = Options.parse(new String[] {"9100", "--bind", "0.0.0.0", "j", "8100", "l.db"});
        assertEquals(new Options(9100, Path.of("j"), 8100, Path.of("l.db"), List.of(InetAddress.getByName("0.0.0.0"))),
                options);
        assertFalse(BindAddresses.localOnly(options.addresses()));
        assertEquals(List.of(InetAddress.getByName("127.0.0.1")),
                Options.parse(new String[] {"9100", "j", "--bind", "127.0.0.1"}).addresses());
    }

    @Test
    void mistakesAreRefusedRatherThanGuessed() {
        String noAddress = assertThrows(IllegalArgumentException.class,
                () -> Options.parse(new String[] {"9000", "--bind"})).getMessage();
        assertTrue(noAddress.contains("--bind needs an address"), noAddress);
        String unknown = assertThrows(IllegalArgumentException.class,
                () -> Options.parse(new String[] {"--bind=0.0.0.0"})).getMessage();
        assertEquals("unknown option --bind=0.0.0.0", unknown);
        assertThrows(IllegalArgumentException.class, () -> Options.parse(new String[] {"9000", "j", "8080", "l.db", "x"}));
        assertThrows(NumberFormatException.class, () -> Options.parse(new String[] {"nine"}));
    }
}
