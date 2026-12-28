const translations: Record<string, string> = {
  'Requires a per-user catalog and a profile with tools enabled.':
    'Kullanıcıya özel katalog ve araç kullanımını destekleyen bir profil gerekir.',
  'Maximum gateway call time in milliseconds. Time before the step’s run starts and time spent waiting for approval do not count. Waiting for a free gateway slot or a rate-limit cooldown counts.':
    'Gateway çağrısının milisaniye cinsinden azami süresi. Adımın run’ı başlamadan önce geçen süre ve onay bekleme süresi sayılmaz. Gateway’de boş yer açılması veya hız sınırının kalkması için beklenen süre sayılır.',
  'Only the owning application can approve a per-user gateway write.':
    'Kullanıcıya özel gateway yazmasını yalnızca isteğin sahibi uygulama onaylayabilir.',
  'Available only to the owning application for an open, confirmed write. Withhold approval if applicationOnly is true and this field is absent.':
    'Yalnızca isteğin sahibi uygulama, açık ve doğrulanmış bir yazma için bu alanı görebilir. applicationOnly doğruysa ve bu alan yoksa onay vermeyin.',
  'Lowercase SHA-256 of the gateway-catalog-v1 projection. Required for per-user registrations, omitted for static gateways.':
    'gateway-catalog-v1 biçimindeki kataloğun küçük harfli SHA-256 özeti. Kullanıcıya özel kataloglarda zorunludur. Sabit gateway için göndermeyin.',
  'Projected MCP definition. The application gateway supplies the source fields and effect in each tool\'s `_meta["patina/gateway"]`. Names are unique across the offer. Third-party annotations never establish a read.':
    'Kullanıcıya sunulan MCP tanımı. Uygulama gateway’i her aracın `_meta["patina/gateway"]` alanında kaynak bilgilerini ve etkiyi belirtir. Adlar katalogda benzersizdir. Üçüncü tarafın beyanı tek başına okuma izni sağlamaz.',
  'Published workflow version and receipt.':
    'Yayımlanan iş akışı sürümü ve yayın kaydı.',
  'Workflow publication receipt.': 'İş akışı yayın kaydı.',
  'Receipt not found.': 'Yayın kaydı bulunamadı.',
  'Generated slots or reviewed candidate. Only application previews can issue a token.':
    'Oluşturulan alanlar veya incelenen aday. Yalnızca uygulama önizlemelerinde belirteç verilir.',
  'Source or destination unavailable.': 'Kaynak veya hedef kullanılamıyor.',
  'Ineligible source or destination conflict.':
    'Kaynak uygun değil veya hedefte çakışma var.',
  'Unsupported source.': 'Kaynak desteklenmiyor.',
  'Omit to infer required string inputs from the templates.':
    'Zorunlu metin girdilerini şablonlardan çıkarmak için boş bırakın.',
  'Required above the direct task count when a pinned agent can call workflows.':
    'Sabitlenmiş bir ajan iş akışı çağırabiliyorsa doğrudan görev sayısını aşan bir değer gerekir.',
  'The application must acknowledge these changes when approving publication.':
    'Uygulama yayımlama sırasında bu değişiklikleri onaylamalıdır.',
  'Issued only to the scoped application. Expires after 15 minutes.':
    'Yalnızca ilgili kapsamdaki uygulamaya verilir. 15 dakika geçerlidir.',
  'New workflow version and rollback receipt.':
    'Yeni iş akışı sürümü ve geri dönüşe ait yayın kaydı.',
  'Worker fleet updating.': 'Worker’lar güncelleniyor.',
  'Management forbidden.': 'Kataloğu yönetme izni yok.',
  'Unavailable entry or dependency.': 'Kayıt veya bağımlılık kullanılamıyor.',
  'Publication conflict.': 'Yayın çakışması.',
  'Unsupported configuration.': 'Yapılandırma desteklenmiyor.',
  'Up to 100 matching execution roots, in ID order.':
    'Kimliğe göre sıralanmış en çok 100 eşleşen kök.',
  'Scoped execution evidence without payloads.':
    'Yetkili kapsam için içerik taşımayan yürütme izi.',
  'The execution, plan or revision was not found.':
    'Yürütme, plan veya revizyon bulunamadı.',
  'Plans in ascending ID order.': 'Kimliğe göre artan sırada planlar.',
  'Active revision, attempts and capacity.':
    'Etkin revizyon, denemeler ve kapasite.',
  'Revisions in ascending number order.':
    'Numaraya göre artan sırada revizyonlar.',
  'Immutable definition including authored task text.':
    'Görev metnini içeren değişmez tanım.',
  'The execution was not found.': 'Yürütme bulunamadı.',
  'Attribution only. Never selects execution behaviour.':
    'Yalnızca ölçümleri gruplar. Yürütme biçimini belirlemez.',
  'A single consistent, payload-free execution trace. Span IDs are Patina UUIDs. Attribute names follow OpenTelemetry `GenAI` and the patina namespace.':
    'İçerik taşımayan tek ve tutarlı bir yürütme izi. Kayıt kimlikleri Patina UUID değerleridir. Alan adları OpenTelemetry `GenAI` ve patina ad alanını kullanır.',
  'Queue nonblank user text (up to 8192 UTF-8 bytes, no NUL) for the next new model request of a standalone Patina run. Acceptance does not guarantee delivery. Observe message.queued and message.applied on the run stream.':
    "Bağımsız bir Patina run'ının sonraki yeni model isteği için boş olmayan kullanıcı metnini sıraya alır (en fazla 8192 UTF-8 baytı, NUL içeremez). Kabul, teslim garantisi vermez. Akışta message.queued ve message.applied olaylarını izleyin.",
  'Original receipt for an identical retry while open.':
    'Kabul sürerken aynı isteği tekrarladığınızda ilk makbuz döner.',
  'Message accepted.': 'Talimat kabul edildi.',
  'Run not found or inaccessible.': 'Run bulunamadı veya erişime kapalı.',
  'Key reused with different text, inbox closed or full (16 pending, 128 KiB).':
    'Anahtar farklı metinle kullanıldı, talimat kabulü kapandı veya kuyruk dolu (16 talimat, 128 KiB).',
  'Invalid instruction text.': 'Talimat metni geçersiz.',
  'Router signing public keys.': 'Patina’nın açık imza anahtarları.',
  'Internal error.': 'İç hata.',
  "The end user's MCP account connections.":
    'Son kullanıcının MCP hesap bağlantıları.',
  'Invalid route parameters, scope headers or request.':
    'Yol parametreleri, kapsam başlıkları veya istek geçersiz.',
  'The bearer credential is missing or invalid.':
    'Bearer anahtarı eksik veya geçersiz.',
  'The connection was removed and its grant revoked.':
    'Bağlantı kaldırıldı ve yetkisi iptal edildi.',
  'The MCP connection was not found.': 'MCP bağlantısı bulunamadı.',
  'The connection is active.': 'Bağlantı etkin.',
  'The confirmation was not found, was used, or has expired.':
    'Doğrulama kodu bulunamadı, kullanılmış veya süresi dolmuş.',
  'The connection changed while it was being authorized.':
    'Bağlantı yetkilendirme sırasında değişti.',
  'The authorization server did not issue a token.':
    'Yetkilendirme sunucusu erişim belirteci vermedi.',
  'Account connections are not configured.':
    'Hesap bağlantıları yapılandırılmamış.',
  'The tools and their permissions.': 'Araçlar ve izinleri.',
  'The active MCP connection was not found.':
    'Etkin MCP bağlantısı bulunamadı.',
  'The connection needs the end user to authorize it again.':
    'Son kullanıcının bağlantıyı yeniden yetkilendirmesi gerekiyor.',
  'The external MCP server is unavailable.': 'Dış MCP sunucusuna erişilemiyor.',
  "The tool's new permission.": 'Aracın yeni izni.',
  'The active MCP connection or the tool was not found.':
    'Etkin MCP bağlantısı veya araç bulunamadı.',
  'The consent attempt started.': 'İzin alma süreci başladı.',
  'The MCP server was not found.': 'MCP sunucusu bulunamadı.',
  'The MCP server does not accept account connections.':
    'MCP sunucusu hesap bağlantılarını kabul etmiyor.',
  "The server's prompts.": 'Sunucunun istemleri.',
  'Profiles available to the application.':
    'Uygulamanın kullanabildiği profiller.',
  'Current run state.': "Run'ın güncel durumu.",
  'The run was not found.': 'Run bulunamadı.',

  'Cancellation requested.': 'İptal istendi.',
  'Resume after this sequence. Takes precedence over Last-Event-ID.':
    'Akış bu sıra numarasından sonra devam eder. Bu değer `Last-Event-ID` başlığından önceliklidir.',
  'Resume after this sequence when after is absent.':
    '`after` yoksa akış bu sıra numarasından sonra devam eder.',
  'Run event stream.': "Run'ın olay akışı.",
  'Each SSE data field is a RunEvent JSON object. The id is the event sequence and the event field is the event type.':
    'Her SSE `data` alanı bir `RunEvent` JSON nesnesidir. `id` olayın sıra numarasını, `event` ise olay türünü belirtir.',
  'The run events are no longer available.':
    "Run'ın olayları artık erişilebilir değil.",
  'Too many event streams are open.': 'Çok fazla olay akışı açık.',
  'Live standalone workflow grant version.':
    'Doğrudan başlatılan iş akışının geçerli yetki sürümü.',
  'Live fenced gateway authority.':
    'Geçerli fence değerine bağlı gateway yetkisi.',
  'The run or live grant was not found.': 'Run veya geçerli yetki bulunamadı.',
  'The expected grant does not match the live grant.':
    'Beklenen yetki geçerli yetkiyle eşleşmiyor.',
  'Run input and any recorded answer.': 'Run girdisi ve varsa kayıtlı yanıt.',
  'Input receipt.': 'Girdi makbuzu.',
  'Input not found.': 'Girdi bulunamadı.',
  'Input closed.': 'Girdi kapalı.',
  'The input was not found.': 'Girdi isteği bulunamadı.',
  'The input is no longer open.': 'Girdi isteği artık açık değil.',
  'Answer recorded.': 'Yanıt kaydedildi.',
  'AI SDK UI message stream.': 'AI SDK arayüz mesajı akışı.',
  'Each SSE data field is a UI chunk JSON object. The final data field is the literal [DONE].':
    'Her SSE `data` alanı, arayüz mesajının bir parçasını içeren JSON nesnesidir. Son `data` alanının değeri `[DONE]` olur.',
  'Session created.': 'Oturum oluşturuldu.',
  'The profile or execution policy is forbidden.':
    'Profile veya yürütme politikasına izin verilmiyor.',
  'The profile revision was not found.': 'Profil revizyonu bulunamadı.',
  'Request body too large.': 'İstek gövdesi çok büyük.',
  'The execution policy or a capability is unsupported.':
    'Yürütme politikası veya bir özellik desteklenmiyor.',
  'Session deletion accepted, or session absent.':
    'Silme isteği kabul edildi veya oturum yok.',
  'The session has an active run.': 'Oturumda etkin bir run var.',
  'Session deletion receipt.': 'Oturumun silme kaydı.',
  'The deletion receipt was not found.': 'Silme kaydı bulunamadı.',
  'Current session files.': 'Oturumdaki mevcut dosyalar.',
  'The session or file was not found.': 'Oturum veya dosya bulunamadı.',
  'Session files are unavailable for this session.':
    'Bu oturumun dosyalarına erişilemiyor.',
  'Stored file metadata.': 'Kaydedilen dosyanın üst verileri.',
  'The session is busy, the path conflicts, or the session file limits were reached.':
    'Oturum meşgul, dosya yolu çakışıyor veya oturumun dosya sınırlarına ulaşıldı.',
  'File exceeds the upload limit.': 'Dosya yükleme sınırını aşıyor.',
  'Session file removed.': 'Oturum dosyası silindi.',
  'The session is busy.': 'Oturum meşgul.',
  'Session file attachment.': 'Oturum dosyası eki.',
  'Include the submission receipt.': 'Gönderim kaydını yanıta ekler.',

  'Run completed within the wait.': 'Run bekleme süresi içinde tamamlandı.',
  'Run accepted or replayed.':
    'Run kabul edildi veya önceki gönderim yinelendi.',
  'The session or run was not found.': 'Oturum veya run bulunamadı.',
  'The idempotency key conflicts or the session is busy.':
    'Idempotency key çakışıyor veya oturum meşgul.',
  'A requested model, limit or capability is unsupported.':
    'İstenen model, sınır veya özellik desteklenmiyor.',
  'Capacity, quota or monthly USD budget exhausted.':
    'Kapasite, kota veya aylık USD bütçesi tükendi.',
  'Submission reconciliation outcome.': 'Gönderim doğrulamasının sonucu.',
  'Settlement page.': "Settlement'ların bir sayfası.",
  'Invalid query.': 'Sorgu geçersiz.',
  'The cursor has expired or is unavailable.':
    'İmlecin süresi doldu veya imleç kullanılamıyor.',
  'Skills in this collection.': "Koleksiyondaki skill'ler.",
  'Existing version with the same package digest.':
    'Aynı paket özetine sahip mevcut sürüm.',
  'New immutable version.': 'Yeni, değiştirilemez sürüm.',
  'Invalid upload parameters or ZIP package.':
    'Yükleme parametreleri veya ZIP paketi geçersiz.',
  'The skill or owning application was not found.':
    'Skill veya sahibi olan uygulama bulunamadı.',
  'ZIP exceeds the upload limit.': 'ZIP paketi yükleme sınırını aşıyor.',
  'Skill file storage is unavailable.':
    'Skill dosyalarının depolama alanına erişilemiyor.',
  'The package already has an immutable version.':
    'Paketin değiştirilemez bir sürümü zaten var.',
  'Invalid request, invalid package, or ambiguous skill selection.':
    'İstek veya paket geçersiz ya da skill seçimi belirsiz.',
  'The application, skill, repository, or ref was not found.':
    'Uygulama, skill, depo veya Git referansı bulunamadı.',
  'The request or GitHub archive exceeds the size limit.':
    'İstek veya GitHub arşivi boyut sınırını aşıyor.',
  'GitHub is rate limited.': 'GitHub istek sınırına ulaşıldı.',
  'GitHub could not be reached or returned an invalid response.':
    'GitHub’a erişilemedi veya GitHub geçersiz yanıt verdi.',
  'One result per entry in file order. A GitHub rate limit fails the remaining entries with a retry reason.':
    'Dosyadaki her girdi için dosya sırasına göre bir sonuç döner. GitHub istek sınırına ulaşılırsa kalan girdiler başarısız olur ve yeniden deneme nedeni belirtilir.',
  'Invalid lock file, route parameters, or shared default.':
    'Kilit dosyası, yol parametreleri veya ortak varsayılan değer geçersiz.',
  'The application was not found.': 'Uygulama bulunamadı.',
  'The lock file exceeds 256 KiB or 64 skills.':
    'Kilit dosyası 256 KiB boyutunu veya 64 skill sınırını aşıyor.',
  'Content type must be application/json.':
    'İçerik türü `application/json` olmalıdır.',
  'Skill removed.': 'Skill silindi.',
  'Invalid route parameters.': 'Yol parametreleri geçersiz.',
  'The skill was not found.': 'Skill bulunamadı.',
  'A run that has not finished uses the skill.':
    "Henüz tamamlanmamış bir run bu skill'i kullanıyor.",
  'Default updated. Null clears the default.':
    'Varsayılan sürüm güncellendi. `null` değeri varsayılanı kaldırır.',
  'Invalid route parameters or request.':
    'Yol parametreleri veya istek geçersiz.',
  'The skill or requested version was not found.':
    'Skill veya istenen sürüm bulunamadı.',
  'The latest version has no GitHub source or changed during sync.':
    'Son sürümün GitHub kaynağı yok veya sürüm eşitleme sırasında değişti.',
  'Versions in descending order.': 'Büyükten küçüğe sıralanmış sürümler.',
  'Previously recorded usage.': 'Önceden kaydedilmiş kullanım.',
  'Usage recorded.': 'Kullanım kaydedildi.',
  'The request or idempotency key is invalid.':
    'İstek veya idempotency key geçersiz.',
  'The run or session was not found.': 'Run veya oturum bulunamadı.',
  'The idempotency key conflicts.': 'Idempotency key çakışıyor.',

  "The end user's token for the server. Router keeps it sealed for this run only.":
    'Son kullanıcının sunucu için erişim belirteci. Patina belirteci yalnızca bu run için şifreli olarak saklar.',
  "The `confirmation` the end user's browser brought back to the return address.":
    'Son kullanıcının tarayıcısının dönüş adresine getirdiği `confirmation` değeri.',
  "An address registered for the application. The end user's browser returns here when consent ends, with `connection`, `status` and the `state` it was given. On `status=authorized` it also carries `confirmation`: confirm it from the application's own session for the same end user, or the connection never activates.":
    'Uygulama için kayıtlı dönüş adresi. İzin süreci bitince tarayıcı `connection`, `status` ve kendisine verilen `state` değeriyle bu adrese döner. `status=authorized` durumunda `confirmation` da iletilir. Bağlantı ancak uygulamada aynı son kullanıcının oturumundan doğrulanırsa etkinleşir.',
  "The end user's answer. `content` goes with `accept` on a form and must match its schema.":
    'Son kullanıcının yanıtı. Formlarda `accept` ile gönderilen `content` formun şemasına uymalıdır.',
  'Append this chunk to the text for this `partId`. A run can include text before a tool call or text later revised by the provider in a separate part. Use the run result for the final answer.':
    'Bu parça, ilgili `partId` metninin devamıdır. Run, araç çağrısından önce üretilen veya sağlayıcının daha sonra ayrı bir parçada düzelttiği metinler içerebilir. Nihai yanıt run sonucundadır.',
  "An external MCP server's progress on a tool call, at most about once a second. `progress` only grows; the message is the server's own words, cut to one short line.":
    'Dış MCP sunucusunun araç çağrısındaki ilerlemesi yaklaşık olarak en fazla saniyede bir bildirilir. `progress` yalnızca artar. Sunucunun mesajı tek bir kısa satıra sığacak şekilde kesilir.',
  'The name the operator gave the server.': 'Operatörün sunucuya verdiği ad.',
  'The skills-lock.json object (at most 256 KiB and 64 skills).':
    '`skills-lock.json` nesnesi (en fazla 256 KiB ve 64 skill).',
  "Single-use and secret: open it once in the end user's browser, never log it.":
    'Son kullanıcının tarayıcısında bir kez açılan gizli adres. Günlüklere kaydedilmemelidir.',
  "A tool the end user's connection can reach and their standing choice for it.":
    'Son kullanıcının bağlantısıyla erişilebilen araç ve kullanıcıya ait kalıcı izin tercihi.',
  "What an external MCP server asks the end user. Show `server` with it: the words and the address are the server's, not Router's or the application's.":
    'Dış MCP sunucusunun son kullanıcıdan istediği girdi, `server` ile birlikte gösterilir. Metin ve adres Patina’ya veya uygulamaya değil, sunucuya aittir.',
  'For a form: a flat JSON Schema object of primitive fields.':
    'Form için yalnızca basit veri türlerinden oluşan tek düzeyli JSON Schema nesnesi.',
  'For a page: an https address to open only when the end user chooses to. Router never opens it, and opening it proves nothing.':
    'Sayfa için yalnızca son kullanıcının seçimiyle açılan HTTPS adresi. Patina adresi açmaz. Adresin açılması herhangi bir şeyi doğrulamaz.',
  'A prompt an external MCP server offers, for an application to show its end user.':
    'Dış MCP sunucusunun uygulama aracılığıyla son kullanıcıya sunduğu istem.',
  'String values only, as MCP prompt arguments are.':
    'MCP istem bağımsız değişkenleri yalnızca metin değerleri alır.',
  'A URI the server listed, or one built from its templates.':
    'Sunucunun listelediği veya şablonlarından oluşturulan URI.',
  'An external MCP server the run may use, chosen by the id the operator registered.':
    "Operatörün kaydettiği kimlikle seçilen, run'ın kullanabileceği dış MCP sunucusu.",
  'Required with `caller_bearer`, refused with `oauth_connection`.':
    '`caller_bearer` ile zorunludur, `oauth_connection` ile kabul edilmez.',
  "The end user's connection to the server; required with `oauth_connection`.":
    'Son kullanıcının sunucuya bağlantısı. `oauth_connection` ile zorunludur.',
  'A prompt of the server Router fetches before the first model turn and adds to the input, like a slash command the end user chose.':
    'Patina’nın ilk model çağrısından önce sunucudan alıp girdiye eklediği istem. Son kullanıcının seçtiği eğik çizgi komutu gibi çalışır.',
  "Resources Router reads before the first model turn and gives the model as input, like an `@` mention. The model may also list and read the server's resources itself.":
    'Patina’nın ilk model çağrısından önce okuyup `@` ile belirtilmiş gibi modele girdi olarak verdiği kaynaklar. Model de sunucunun kaynaklarını listeleyebilir ve okuyabilir.',
  "An end user's standing choice for one tool of an external MCP server.":
    'Son kullanıcının dış MCP sunucusundaki bir araç için kalıcı izin tercihi.',
  'Decimal USD with up to nine fractional digits and a maximum of 999999.999999999.':
    'ABD doları cinsinden, virgülden sonra en fazla dokuz basamaklı tutar. Üst sınır `999999.999999999` değeridir.',
  'Defaults to the server time. Must be within run retention and at most 24 hours ahead.':
    "Varsayılan değer sunucu saatidir. Run'ın saklama süresi içinde olmalı ve sunucu saatinden en fazla 24 saat ileride olmalıdır.",
  'Up to 16 attribution tags, with the same key and value limits as run tags.':
    'En fazla 16 ilişkilendirme etiketi. Anahtar ve değer sınırları run etiketleriyle aynıdır.',
  'Further detail about the failure code, where available.':
    'Varsa hata koduyla ilgili ek ayrıntı.',
  'JSON Schema for the final answer. Runs stream JSON as text deltas before validation. Use the run result as the authoritative output. A schema mismatch fails the run with `provider_error` and reason `output_schema_mismatch`.':
    'Nihai yanıtın JSON şeması. JSON, doğrulamadan önce metin parçaları halinde aktarılır. Nihai çıktı run sonucudur. Şema uyuşmazlığında run `provider_error` hatası ve `output_schema_mismatch` nedeniyle başarısız olur.',
  'Narrows the skills the model may load to these names; `[]` turns skills off. Omitted, the run sees every skill the application can use.':
    "Modelin yükleyebileceği skill'leri bu adlarla sınırlar. `[]` skill'leri kapatır. Alan belirtilmezse run, uygulamanın kullanabildiği tüm skill'leri görür.",
};

export function translateDescriptions(value: unknown) {
  if (!value || typeof value !== 'object') return;
  if ('description' in value && typeof value.description === 'string') {
    const translated = translations[value.description.replaceAll(/\s+/g, ' ')];
    if (translated) value.description = translated;
  }
  for (const child of Object.values(value)) translateDescriptions(child);
}
