package com.jobprep.gputask;

import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.jobprep.gputask.auth.AuthMapper;
import com.jobprep.gputask.auth.Tokens;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

/** 登录和错误码。 */
@SpringBootTest
@AutoConfigureMockMvc
class ApiTest {

    @Autowired MockMvc mvc;
    @Autowired AuthMapper auth;

    @BeforeEach
    void accounts() {
        auth.saveUser("api-user", "MEMBER", Tokens.sha256("user-token"), 1);
        auth.saveWorker("api-worker", Tokens.sha256("worker-token"), 1);
    }

    @Test
    void tokensAreCheckedAndNotInterchangeable() throws Exception {
        mvc.perform(get("/api/me")).andExpect(status().isUnauthorized());
        mvc.perform(get("/api/me").header("Authorization", "Bearer wrong")).andExpect(status().isUnauthorized());
        mvc.perform(get("/api/me").header("Authorization", "Bearer worker-token")).andExpect(status().isUnauthorized());
        mvc.perform(get("/api/me").header("Authorization", "Bearer user-token")).andExpect(status().isOk())
                .andExpect(content().string(containsString("api-user")));
        mvc.perform(post("/worker/claim").header("Authorization", "Bearer user-token")
                .contentType(MediaType.APPLICATION_JSON).content("{\"freeGpu\":0}")).andExpect(status().isUnauthorized());
        mvc.perform(post("/worker/claim").header("Authorization", "Bearer worker-token")
                .contentType(MediaType.APPLICATION_JSON).content("{\"freeGpu\":0}")).andExpect(status().isNoContent());
        mvc.perform(get("/index.html")).andExpect(status().isOk());
    }

    @Test
    void errorsKeepTheirStatusCode() throws Exception {
        String user = "Bearer user-token";
        mvc.perform(get("/api/nope").header("Authorization", user)).andExpect(status().isNotFound());
        mvc.perform(get("/api/tasks/999999").header("Authorization", user)).andExpect(status().isNotFound());
        mvc.perform(get("/api/tasks/abc").header("Authorization", user)).andExpect(status().isBadRequest());
        mvc.perform(get("/api/tasks?status=X").header("Authorization", user)).andExpect(status().isBadRequest());
        mvc.perform(post("/api/me").header("Authorization", user)).andExpect(status().isMethodNotAllowed());
        mvc.perform(post("/api/tasks").header("Authorization", user).contentType(MediaType.APPLICATION_JSON)
                .content("{bad")).andExpect(status().isBadRequest());
        mvc.perform(post("/worker/claim").header("Authorization", "Bearer worker-token")
                .contentType(MediaType.APPLICATION_JSON).content("{\"freeGpu\":9}")).andExpect(status().isBadRequest());
    }
}
