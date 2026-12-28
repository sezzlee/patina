export const applicationGateway = {
  slug: 'application-gateway',
  title: {
    en: 'Application gateway',
    tr: "Uygulama gateway'i",
  },
  operations: {
    getRouterJwks: {
      en: {
        title: 'Get public signing keys',
        description:
          'Returns the public signing keys of Patina as a JWKS. No security scheme is specified.',
      },
      tr: {
        title: 'Açık imza anahtarlarını al',
        description:
          'Patina’nın açık imza anahtarlarını JWKS biçiminde döndürür. Bu işlem için güvenlik şeması belirtilmemiştir.',
      },
    },
    getGatewayGrant: {
      en: {
        title: 'Get a gateway grant',
        description:
          'actor.getGatewayGrant(runId) returns the live grant without its token. Returns 404 not_found if the run has no live fenced grant.',
      },
      tr: {
        title: 'Gateway yetkisini al',
        description:
          "actor.getGatewayGrant(runId) run'ın geçerli gateway yetkisini döndürür. Yanıtta token yer almaz. Geçerli yetki yoksa 404 not_found döner.",
      },
    },
    rotateGatewayGrant: {
      en: {
        title: 'Rotate a gateway grant',
        description:
          'actor.rotateGatewayGrant(runId, body) renews a root run and all inheriting workflows and steps. A missing run returns 404 not_found. A stale version in expected returns 409 conflict.',
      },
      tr: {
        title: 'Gateway yetkisini yenile',
        description:
          'actor.rotateGatewayGrant(runId, body) kök run ve ondan yetki alan tüm iş akışları ile adımlar için gateway yetkisini yeniler. Run bulunamazsa 404 not_found, expected alanındaki sürüm güncel değilse 409 conflict döner.',
      },
    },
  },
};

export const externalMcp = {
  slug: 'external-mcp',
  title: {
    en: 'External MCP',
    tr: 'Dış MCP',
  },
  operations: {
    listMcpConnections: {
      en: {
        title: 'List MCP connections',
        description:
          'Returns the end user’s MCP account connections, their status and scopes.',
      },
      tr: {
        title: 'MCP bağlantılarını listele',
        description:
          'Son kullanıcının MCP hesap bağlantılarını, durumlarını ve izin kapsamlarını döndürür.',
      },
    },
    connectMcpServer: {
      en: {
        title: 'Connect an MCP account',
        description:
          'Starts connecting the end user’s account on an external MCP server. Returns the connection ID, one-time authorization URL and expiration time.',
      },
      tr: {
        title: 'MCP hesabını bağla',
        description:
          'Son kullanıcının dış MCP sunucusundaki hesabı için bağlantı sürecini başlatır. Yanıtta bağlantı kimliği, tek kullanımlık yetkilendirme adresi ve son geçerlilik zamanı yer alır.',
      },
    },
    confirmMcpConnection: {
      en: {
        title: 'Confirm an MCP connection',
        description:
          'Activates the connection authorized by the end user with the confirmation sent to the return address. The confirmation expires after two minutes.',
      },
      tr: {
        title: 'MCP bağlantısını doğrula',
        description:
          'Son kullanıcının yetkilendirdiği bağlantıyı dönüş adresine gelen doğrulama koduyla etkinleştirir. Kod iki dakika geçerlidir.',
      },
    },
    disconnectMcpConnection: {
      en: {
        title: 'Disconnect an MCP account',
        description:
          'Removes the MCP connection and revokes its authorization.',
      },
      tr: {
        title: 'MCP bağlantısını kaldır',
        description:
          'MCP bağlantısını kaldırır ve bağlantıya verilen yetkiyi iptal eder.',
      },
    },
    listMcpConnectionTools: {
      en: {
        title: 'List MCP connection tools',
        description:
          'Reads the tools a run can access through this connection directly from the server. Returns the end user’s permission choice for each tool.',
      },
      tr: {
        title: 'MCP bağlantısındaki araçları listele',
        description:
          "Run'ın bu bağlantıyla erişebileceği araçları doğrudan sunucudan okur. Her araç için son kullanıcının izin tercihini döndürür.",
      },
    },
    setMcpToolPermission: {
      en: {
        title: 'Set an MCP tool permission',
        description:
          'Sets the end user’s permission choice for a tool. Read-only tools cannot use ask; for other tools, always_allow applies only to the current definition.',
      },
      tr: {
        title: 'MCP aracının iznini ayarla',
        description:
          'Son kullanıcının bir araç için izin tercihini ayarlar. Salt okunur araçlarda ask seçilemez; diğer araçlarda always_allow yalnızca aracın mevcut tanımı için geçerlidir.',
      },
    },
    listMcpServerPrompts: {
      en: {
        title: 'List MCP server prompts',
        description:
          'Reads the prompts offered by an external MCP server through the end user’s connection.',
      },
      tr: {
        title: 'MCP sunucusundaki istemleri listele',
        description:
          'Dış MCP sunucusunun sunduğu istemleri son kullanıcının bağlantısı üzerinden okur.',
      },
    },
  },
};
