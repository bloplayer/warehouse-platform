package com.warehouse;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.ibatis.annotations.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.context.HttpSessionSecurityContextRepository;
import org.springframework.security.web.context.SecurityContextHolderFilter;
import org.springframework.security.web.csrf.CsrfToken;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.filter.OncePerRequestFilter;

record Actor(long id, String username, String role) implements Serializable {
    boolean admin() { return "ADMIN".equals(role); }
    List<GrantedAuthority> authorities() { return List.of(new SimpleGrantedAuthority("ROLE_" + role)); }
}

@Mapper
interface Accounts {
    record Account(long id, String username, String passwordHash, String role, boolean enabled) {
        Actor actor() { return new Actor(id, username, role); }
    }
    @Select("SELECT id,username,password_hash AS passwordHash,role,enabled FROM account WHERE username=#{name}")
    Account find(String name);
    @Select("SELECT id,username,password_hash AS passwordHash,role,enabled FROM account WHERE id=#{id}")
    Account get(long id);
    @Select("SELECT id,username,password_hash AS passwordHash,role,enabled FROM account ORDER BY id")
    List<Account> list();
    @Insert("INSERT INTO account(username,password_hash,role) VALUES(#{name},#{hash},#{role})")
    void add(@Param("name") String name, @Param("hash") String hash, @Param("role") String role);
    @Select("SELECT initialized FROM bootstrap_guard WHERE id=1")
    boolean initialized();
    @Select("SELECT initialized FROM bootstrap_guard WHERE id=1 FOR UPDATE")
    boolean lockBootstrap();
    @Update("UPDATE bootstrap_guard SET initialized=TRUE WHERE id=1")
    void finishBootstrap();
    @Update("UPDATE account SET enabled=#{enabled} WHERE id=#{id}")
    void enable(@Param("id") long id, @Param("enabled") boolean enabled);
}

@Service
class Identity {
    private record Rate(long minute, int hits) {}
    private final Map<String, Rate> rates = new ConcurrentHashMap<>();
    final Accounts accounts;
    private final ConfigurationValues config;
    private final BCryptPasswordEncoder encoder = new BCryptPasswordEncoder(12);
    private final String dummy = encoder.encode("fixed-account-verification-placeholder");

    Identity(Accounts accounts, ConfigurationValues config) {
        this.accounts = accounts;
        this.config = config;
    }

    Accounts accounts() { return accounts; }

    void rateLimit(String ip) {
        long minute = System.currentTimeMillis() / 60000;
        if (rates.size() >= 2048) rates.entrySet().removeIf(e -> e.getValue().minute() < minute);
        if (rates.size() >= 2048 && !rates.containsKey(ip)) throw tooMany();
        Rate rate = rates.compute(ip, (key, old) ->
            new Rate(minute, old != null && old.minute() == minute ? old.hits() + 1 : 1));
        if (rate.hits() > 12) throw tooMany();
    }
    private Api tooMany() { return new Api(HttpStatus.TOO_MANY_REQUESTS, "RATE_LIMIT", "请稍后重试登录"); }

    @Transactional
    public Actor bootstrap(JsonNode payload) {
        String token = Json.must(payload, "token", 1000);
        if (!ConfigurationValues.matches(config.bootstrapToken, token)) throw Api.deny("初始化凭据无效");
        if (accounts.lockBootstrap()) throw Api.conflict("平台已初始化");
        Accounts.Account account = create(payload, "ADMIN");
        accounts.finishBootstrap();
        return account.actor();
    }

    Accounts.Account create(JsonNode payload, String role) {
        String name = Json.must(payload, "username", 64);
        String password = password(payload, true);
        if (!name.matches("[A-Za-z0-9][A-Za-z0-9_.-]{2,63}")) throw Api.bad("用户名须为 3 至 64 个字母、数字、点、下划线或连字符");
        if (!List.of("ADMIN", "USER").contains(role)) throw Api.bad("角色无效");
        try {
            accounts.add(name, encoder.encode(password), role);
        } catch (DuplicateKeyException error) {
            throw Api.conflict("用户名已存在");
        }
        return accounts.find(name);
    }

    Actor authenticate(JsonNode payload) {
        String name = Json.must(payload, "username", 64);
        String password = password(payload, false);
        Accounts.Account account = accounts.find(name);
        boolean valid = encoder.matches(password, account == null ? dummy : account.passwordHash());
        if (!valid || account == null || !account.enabled()) {
            throw new Api(HttpStatus.UNAUTHORIZED, "LOGIN_FAILED", "用户名或密码无效，或账号已停用");
        }
        return account.actor();
    }

    private String password(JsonNode body, boolean creating) {
        JsonNode password = body.path("password");
        if (!password.isTextual() || password.textValue().isEmpty() ||
                password.textValue().getBytes(StandardCharsets.UTF_8).length > 72 ||
                (creating && password.textValue().length() < 12)) {
            throw Api.bad("密码长度无效。新密码至少 12 个字符，最多 72 个 UTF-8 字节");
        }
        return password.textValue();
    }

    @Transactional
    public Accounts.Account change(long id, boolean enabled, Actor operator) {
        if (id == operator.id()) throw Api.bad("不能停用当前管理员");
        if (accounts.get(id) == null) throw Api.missing("账号不存在");
        accounts.enable(id, enabled);
        return accounts.get(id);
    }
}

@Configuration
class PlatformSecurity {
    @Bean
    HttpSessionSecurityContextRepository sessionSecurity() { return new HttpSessionSecurityContextRepository(); }

    @Bean
    SecurityFilterChain platformChain(HttpSecurity http, Accounts accounts,
                                     HttpSessionSecurityContextRepository sessions, Json json) throws Exception {
        http.securityContext(context -> context.securityContextRepository(sessions))
            .csrf(csrf -> csrf.ignoringRequestMatchers("/internal/**"))
            .logout(logout -> logout.logoutUrl("/api/auth/logout")
                .logoutSuccessHandler((request,response,authentication) -> response.setStatus(204)))
            .exceptionHandling(errors -> errors.authenticationEntryPoint((req,res,error) ->
                securityError(res, json, 401, "UNAUTHENTICATED", "请先登录"))
                .accessDeniedHandler((req,res,error) -> {
                    if (error instanceof org.springframework.security.web.csrf.CsrfException) {
                        securityError(res, json, 403, "CSRF_INVALID", "会话令牌已失效，请重试");
                    } else {
                        securityError(res, json, 403, "DENIED", "操作未授权");
                    }
                }))
            .authorizeHttpRequests(rules -> rules
                .requestMatchers("/api/auth/login", "/api/auth/bootstrap", "/api/auth/csrf", "/actuator/health", "/actuator/health/**", "/internal/**", "/error").permitAll()
                .requestMatchers("/api/admin/**").hasRole("ADMIN")
                .requestMatchers("/api/**").authenticated().anyRequest().denyAll())
            .addFilterAfter(new OncePerRequestFilter() {
                @Override protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                    jakarta.servlet.FilterChain chain) throws jakarta.servlet.ServletException, java.io.IOException {
                    var context = SecurityContextHolder.getContext();
                    if (context.getAuthentication() != null && context.getAuthentication().getPrincipal() instanceof Actor user) {
                        Accounts.Account current = accounts.get(user.id());
                        if (current == null || !current.enabled()) {
                            SecurityContextHolder.clearContext();
                            var session = request.getSession(false);
                            if (session != null) session.invalidate();
                        }
                    }
                    chain.doFilter(request, response);
                }
            }, SecurityContextHolderFilter.class);
        return http.build();
    }

    private void securityError(HttpServletResponse response, Json json, int status, String code,
                               String message) throws java.io.IOException {
        response.setStatus(status);
        response.setContentType("application/json;charset=UTF-8");
        response.getWriter().write(json.write(Api.error(code, message)));
    }
}

@RestController
@RequestMapping("/api")
class IdentityController {
    record UserView(long id, String username, String role, boolean enabled) {
        static UserView from(Accounts.Account row) {
            return new UserView(row.id(), row.username(), row.role(), row.enabled());
        }
    }

    private final Identity identity;
    private final HttpSessionSecurityContextRepository security;
    IdentityController(Identity identity, HttpSessionSecurityContextRepository security) {
        this.identity = identity;
        this.security = security;
    }

    @GetMapping("/auth/bootstrap")
    Map<String, Boolean> status() { return Map.of("initialized", identity.accounts().initialized()); }

    @PostMapping("/auth/bootstrap")
    Actor bootstrap(@RequestBody JsonNode body, HttpServletRequest request) {
        identity.rateLimit(request.getRemoteAddr());
        return identity.bootstrap(body);
    }

    @GetMapping("/auth/csrf")
    Map<String, String> csrf(CsrfToken token) {
        return Map.of("headerName", token.getHeaderName(), "token", token.getToken());
    }

    @PostMapping("/auth/login")
    Actor login(@RequestBody JsonNode payload, HttpServletRequest request, HttpServletResponse response) {
        identity.rateLimit(request.getRemoteAddr());
        Actor actor = identity.authenticate(payload);
        request.getSession(true);
        request.changeSessionId();
        var context = SecurityContextHolder.createEmptyContext();
        context.setAuthentication(UsernamePasswordAuthenticationToken.authenticated(actor, null, actor.authorities()));
        SecurityContextHolder.setContext(context);
        security.saveContext(context, request, response);
        return actor;
    }

    @GetMapping("/auth/me") Actor me(@AuthenticationPrincipal Actor current) { return current; }

    @GetMapping("/admin/users")
    List<UserView> users() { return identity.accounts().list().stream().map(UserView::from).toList(); }

    @PostMapping("/admin/users")
    UserView create(@RequestBody JsonNode body) {
        return UserView.from(identity.create(body, Json.must(body, "role", 10)));
    }

    @PatchMapping("/admin/users/{id}")
    UserView change(@PathVariable long id, @RequestBody JsonNode body, @AuthenticationPrincipal Actor actor) {
        if (!body.path("enabled").isBoolean()) throw Api.bad("enabled 必须是布尔值");
        return UserView.from(identity.change(id, body.path("enabled").asBoolean(), actor));
    }
}
