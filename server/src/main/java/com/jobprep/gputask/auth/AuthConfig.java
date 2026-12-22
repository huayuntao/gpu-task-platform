package com.jobprep.gputask.auth;

import java.util.function.Function;

import com.jobprep.gputask.common.ApiException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/**
 * 登录检查：/api/** 要成员令牌，/worker/** 要执行机令牌；页面本身（静态文件）不用登录。
 * 用拦截器而不是过滤器：它和 Controller 用同一套路径匹配，不会出现接口能访问、登录检查却漏掉的情况。
 */
@Configuration
public class AuthConfig implements WebMvcConfigurer {

    /** 通过后把 Caller 放进请求，Controller 用 @RequestAttribute 取。 */
    public static final String CALLER = "caller";

    private final AuthMapper auth;

    public AuthConfig(AuthMapper auth) {
        this.auth = auth;
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(new TokenCheck(auth::findUser)).addPathPatterns("/api/**");
        registry.addInterceptor(new TokenCheck(auth::findWorker)).addPathPatterns("/worker/**");
        registry.addInterceptor(new AdminOnly()).addPathPatterns("/api/admin/**");
    }

    private record AdminOnly() implements HandlerInterceptor {

        @Override
        public boolean preHandle(HttpServletRequest req, HttpServletResponse res, Object handler) {
            if (!((Caller) req.getAttribute(CALLER)).admin()) {
                throw ApiException.forbidden("只有管理员能操作");
            }
            return true;
        }
    }

    private record TokenCheck(Function<String, Caller> find) implements HandlerInterceptor {

        @Override
        public boolean preHandle(HttpServletRequest req, HttpServletResponse res, Object handler) {
            if (req.getAttribute(CALLER) != null) {
                return true;        // 异步的接口算完以后，框架会再走一遍这里，不用再查一次数据库
            }
            String header = req.getHeader("Authorization");
            Caller caller = header != null && header.startsWith("Bearer ")
                    ? find.apply(Tokens.sha256(header.substring(7).trim())) : null;
            if (caller == null) {
                throw ApiException.unauthorized("令牌不正确，请重新登录");
            }
            req.setAttribute(CALLER, caller);
            return true;
        }
    }
}
