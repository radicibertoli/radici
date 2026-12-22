/* Radici — connection to Supabase (database, logins, photos, live updates).
   The publishable key below is meant to be public: what each person can read or change
   is enforced by the database rules in supabase/01_schema.sql. */
const SB_URL = 'https://sdzkhvvhtvycgtceuuhp.supabase.co';
const SB_KEY = 'sb_publishable_wuhewmJyROge7tC9Y61YDw_fqpKCXvQ';
const PHOTO_BASE = SB_URL + '/storage/v1/object/public/photos/';

const sb = window.supabase.createClient(SB_URL, SB_KEY, {
  auth: { persistSession: true, autoRefreshToken: true, detectSessionInUrl: false }
});

/* ---------- small helpers ---------- */
function sbCheck(r) {
  if (r && r.error) {
    const e = new Error(r.error.message || 'Database error');
    e.code = r.error.code === '42501' ? 'permission' : (r.error.code || 'db');
    throw e;
  }
  return r ? r.data : null;
}
const FAM_IN = { name: 'name', code: 'code', ownerId: 'owner_id', helpers: 'helpers', selfEdit: 'self_edit' };
function famOut(r) { return r ? { name: r.name, code: r.code, ownerId: r.owner_id, helpers: r.helpers || [], selfEdit: !!r.self_edit } : null; }
function famIn(d) { const o = {}; for (const k in d) if (FAM_IN[k]) o[FAM_IN[k]] = d[k]; return o; }
function parsePath(path) {
  const s = String(path).split('/');
  if (s[0] !== 'trees' || !s[1]) throw new Error('Unknown path ' + path);
  return { fid: s[1], table: s[2] || null, id: s[3] || null };
}

/* ---------- photos ---------- */
async function uploadPhoto(fid, id, dataUrl) {
  const blob = await (await fetch(dataUrl)).blob();
  const path = `${fid}/${id}-${Date.now().toString(36)}.jpg`;
  sbCheck(await sb.storage.from('photos').upload(path, blob, { contentType: 'image/jpeg' }));
  return PHOTO_BASE + path;
}
async function prepPhoto(fid, id, data) {
  if (data && typeof data.photo === 'string' && data.photo.startsWith('data:')) {
    return { ...data, photo: await uploadPhoto(fid, id, data.photo) };
  }
  return data;
}

/* ---------- reading a whole table for one family, then keeping it live ---------- */
async function fetchAll(table, fid) {
  const out = []; const step = 1000;
  for (let from = 0; ; from += step) {
    const rows = sbCheck(await sb.from(table).select('id,data').eq('family_id', fid).range(from, from + step - 1));
    out.push(...rows);
    if (rows.length < step) break;
  }
  return out;
}
const LIVE = new Map();
const liveRefresh = (table, fid) => { const f = LIVE.get(table + ':' + fid); return f ? f() : Promise.resolve(); };
function liveTable(table, fid, cb, onErr) {
  let rows = new Map(), ready = false, dead = false, subscribedOnce = false;
  let PH = new Map(), FL = new Map();
  const withPhone = r => { if (table !== 'people') return r.data; const d = { ...r.data }; delete d.phone; const v = PH.get(r.id), f = FL.get(r.id);
    d.phone = v && v.phone ? v.phone : ''; d.phoneVis = (v && v.visibility) || (f && f.visibility) || ''; d.phoneLock = !d.phone && !!(f && f.has_phone); return d; };
  const loadPhones = async () => { if (table !== 'people') return; try {
    const [a, b] = await Promise.all([sb.from('person_phones').select('person_id,phone,visibility').eq('family_id', fid), sb.rpc('phone_flags', { fid })]);
    if (!a.error) PH = new Map(a.data.map(x => [x.person_id, x])); if (!b.error) FL = new Map((b.data || []).map(x => [x.person_id, x])); } catch (e) {} };
  const emit = () => { if (!dead) cb({ docs: [...rows.values()].map(r => ({ id: r.id, data: () => withPhone(r) })), empty: rows.size === 0 }); };
  const load = async () => {
    try { const [all] = await Promise.all([fetchAll(table, fid), loadPhones()]); if (dead) return; rows = new Map(all.map(r => [r.id, r])); ready = true; emit(); }
    catch (e) { onErr && onErr(e); }
  };
  const ch = sb.channel(`${table}-${fid}-${Math.random().toString(36).slice(2)}`)
    .on('postgres_changes', { event: 'INSERT', schema: 'public', table, filter: `family_id=eq.${fid}` }, p => { rows.set(p.new.id, { id: p.new.id, data: p.new.data }); if (ready) emit(); })
    .on('postgres_changes', { event: 'UPDATE', schema: 'public', table, filter: `family_id=eq.${fid}` }, p => { rows.set(p.new.id, { id: p.new.id, data: p.new.data }); if (ready) emit(); })
    .on('postgres_changes', { event: 'DELETE', schema: 'public', table }, p => { if (p.old && p.old.family_id === fid) { rows.delete(p.old.id); if (ready) emit(); } })
    .subscribe(status => { if (status === 'SUBSCRIBED') { if (subscribedOnce) load(); subscribedOnce = true; } });
  const ch2 = table === 'people' ? sb.channel(`ph-${fid}-${Math.random().toString(36).slice(2)}`)
    .on('postgres_changes', { event: '*', schema: 'public', table: 'person_phones', filter: `family_id=eq.${fid}` }, async () => { await loadPhones(); if (ready) emit(); }).subscribe() : null;
  const vis = () => { if (document.visibilityState === 'visible' && ready) load(); };
  document.addEventListener('visibilitychange', vis);
  LIVE.set(table + ':' + fid, load);
  load();
  return () => { dead = true; if (LIVE.get(table + ':' + fid) === load) LIVE.delete(table + ':' + fid); document.removeEventListener('visibilitychange', vis); sb.removeChannel(ch); if (ch2) sb.removeChannel(ch2); };
}

/* ---------- the same small API the app already used ---------- */
const db = {
  doc(path) {
    const { fid, table, id } = parsePath(path);
    if (!table) return {
      async get() { const d = sbCheck(await sb.from('families').select('*').eq('id', fid).maybeSingle()); return { id: fid, exists: !!d, data: () => famOut(d) }; },
      async update(x) { const r = sbCheck(await sb.from('families').update(famIn(x)).eq('id', fid).select('id')); if (!r.length) { const e = new Error('not allowed'); e.code = 'permission'; throw e; } },
      onSnapshot(cb, onErr) {
        let dead = false;
        const load = async () => { try { const d = sbCheck(await sb.from('families').select('*').eq('id', fid).maybeSingle()); if (!dead) cb({ id: fid, exists: !!d, data: () => famOut(d) }); } catch (e) { onErr && onErr(e); } };
        const ch = sb.channel(`fam-${fid}-${Math.random().toString(36).slice(2)}`)
          .on('postgres_changes', { event: '*', schema: 'public', table: 'families', filter: `id=eq.${fid}` }, load).subscribe();
        load();
        return () => { dead = true; sb.removeChannel(ch); };
      }
    };
    return {
      async get() { const d = sbCheck(await sb.from(table).select('id,data').eq('family_id', fid).eq('id', id).maybeSingle()); return { id, exists: !!d, data: () => d && d.data }; },
      async set(x) { x = await prepPhoto(fid, id, x); sbCheck(await sb.from(table).upsert({ family_id: fid, id, data: x })); await liveRefresh(table, fid); },
      async update(x) { x = await prepPhoto(fid, id, x); sbCheck(await sb.rpc('patch_doc', { tbl: table, fid, did: id, patch: x })); await liveRefresh(table, fid); },
      async delete() { const r = sbCheck(await sb.from(table).delete().eq('family_id', fid).eq('id', id).select('id')); if (!r.length) { const e = new Error('not allowed'); e.code = 'permission'; throw e; } await liveRefresh(table, fid); }
    };
  },
  collection(path) {
    const { fid, table } = parsePath(path);
    return { onSnapshot(cb, onErr) { return liveTable(table, fid, cb, onErr); } };
  }
};

/* ---------- families ---------- */
async function rdMyFamilies(uid) {
  const rows = sbCheck(await sb.from('members').select('family_id, families(*)').eq('user_id', uid));
  const out = new Map();
  for (const r of rows) if (r.families) out.set(r.family_id, famOut(r.families));
  return out;
}
async function rdCreateFamily(name) { return sbCheck(await sb.rpc('create_family', { fname: name })); }
async function rdJoinFamily(code) { return sbCheck(await sb.rpc('join_family', { fcode: code })); }
async function rdFamilyCounts(fid) {
  const r = await sb.from('people').select('id', { count: 'exact', head: true }).eq('family_id', fid); sbCheck(r);
  return { people: r.count || 0, members: (await rdMembers(fid)).length };
}
/* every file under <family>/ in one bucket (files sit directly there or in one folder per person) */
async function rdFilesOf(bucket, dir, deep) {
  const out = [];
  for (let offset = 0; ; offset += 1000) {
    const l = sbCheck(await sb.storage.from(bucket).list(dir, { limit: 1000, offset })) || [];
    for (const f of l) { if (f.id) out.push(dir + '/' + f.name); else if (deep) out.push(...await rdFilesOf(bucket, dir + '/' + f.name, false)); }
    if (l.length < 1000) return out;
  }
}
/* the database lets only the creator do this; everything that belongs to the family goes with it */
async function rdDeleteFamily(fid) {
  if (!fid) throw new Error('no family');
  const own = sbCheck(await sb.from('families').select('owner_id').eq('id', fid).single());
  if (own.owner_id !== (await sb.auth.getUser()).data.user.id) { const e = new Error('not allowed'); e.code = 'permission'; throw e; }
  for (const b of ['photos', 'memories', 'posts', 'stories', 'chat']) { // files first: once the family is gone nobody may touch them
    try { const l = await rdFilesOf(b, fid, true); for (let i = 0; i < l.length; i += 100) await sb.storage.from(b).remove(l.slice(i, i + 100)); } catch (e) {}
  }
  rdNoRows(sbCheck(await sb.from('families').delete().eq('id', fid).select('id')));
}
/* a relative who is not an admin adds someone to the tree (database update 41) */
async function rdAddRelative(fid, rel, to, other, person, wedding) {
  person = await prepPhoto(fid, 'new', person);
  const id = sbCheck(await sb.rpc('add_relative', { fid, rel, to_id: to, other_id: other, person, wedding }));
  await Promise.all([liveRefresh('people', fid), liveRefresh('unions', fid)]);
  return id;
}
async function rdMembers(fid) { return sbCheck(await sb.rpc('family_members', { fid })) || []; }

/* ---------- chat ---------- */
async function rdLoadMessages(fid, limit = 500) {
  const rows = sbCheck(await sb.from('messages').select('*').eq('family_id', fid).order('created_at', { ascending: false }).limit(limit));
  return rows.reverse();
}
async function rdSend(fid, me, to, body, gid, image, replyTo) {
  const row = { family_id: fid, sender_id: me, recipient_id: gid ? null : (to || null), group_id: gid || null, body };
  if (image) row.image = image;
  if (replyTo) row.reply_to = replyTo;
  return sbCheck(await sb.from('messages').insert(row).select().single());
}
/* chat photos: private bucket "chat", <family>/<sender>/<uuid>.jpg */
async function rdChatImage(fid, me, dataUrl) {
  const blob = await (await fetch(dataUrl)).blob();
  const path = `${fid}/${me}/${crypto.randomUUID()}.jpg`;
  sbCheck(await sb.storage.from('chat').upload(path, blob, { contentType: 'image/jpeg' }));
  return path;
}
async function rdChatUrl(path) {
  const { data, error } = await sb.storage.from('chat').createSignedUrl(path, 3600);
  if (error) throw error;
  return data.signedUrl;
}
/* ---------- chat groups ---------- */
async function rdGroups(fid) {
  const gs = sbCheck(await sb.from('chat_groups').select('*').eq('family_id', fid).order('created_at')) || [];
  if (!gs.length) return [];
  const ms = sbCheck(await sb.from('chat_group_members').select('group_id,user_id').in('group_id', gs.map(g => g.id))) || [];
  gs.forEach(g => g.members = ms.filter(m => m.group_id === g.id).map(m => m.user_id));
  let pp = [];
  try { pp = await rdGroupPeople(gs.map(g => g.id)); } catch (e) {}
  gs.forEach(g => g.pending = pp.filter(x => x.group_id === g.id).map(x => x.person_id));
  return gs;
}
async function rdCreateGroup(fid, me, name, users) {
  const id = crypto.randomUUID();
  sbCheck(await sb.from('chat_groups').insert({ id, family_id: fid, name, created_by: me }));
  const rows = users.filter(u => u !== me).map(u => ({ group_id: id, user_id: u, family_id: fid }));
  if (rows.length) sbCheck(await sb.from('chat_group_members').insert(rows));
  return id;
}
async function rdGroupAdd(fid, gid, users) {
  if (users.length) sbCheck(await sb.from('chat_group_members').insert(users.map(u => ({ group_id: gid, user_id: u, family_id: fid }))));
}
async function rdGroupRemove(gid, uid) { sbCheck(await sb.from('chat_group_members').delete().eq('group_id', gid).eq('user_id', uid)); }
async function rdRenameGroup(gid, name) { sbCheck(await sb.from('chat_groups').update({ name }).eq('id', gid)); }
async function rdDeleteGroup(gid) { sbCheck(await sb.from('chat_groups').delete().eq('id', gid)); }
function rdLiveGroups(cb) {
  const ch = sb.channel(`grp-${Math.random().toString(36).slice(2)}`)
    .on('postgres_changes', { event: '*', schema: 'public', table: 'chat_group_members' }, () => cb())
    .on('postgres_changes', { event: '*', schema: 'public', table: 'chat_groups' }, () => cb())
    .subscribe();
  return () => sb.removeChannel(ch);
}
function rdLiveMessages(fid, cb) {
  const ch = sb.channel(`msg-${fid}-${Math.random().toString(36).slice(2)}`)
    .on('postgres_changes', { event: 'INSERT', schema: 'public', table: 'messages', filter: `family_id=eq.${fid}` }, p => cb(p.new))
    .subscribe();
  return () => sb.removeChannel(ch);
}

/* ---------- accounts ---------- */
async function rdEnsureProfile(user) {
  const name = (user.user_metadata && user.user_metadata.display_name) || '';
  const cur = sbCheck(await sb.from('profiles').select('display_name').eq('id', user.id).maybeSingle());
  if (!cur) sbCheck(await sb.from('profiles').insert({ id: user.id, display_name: name }));
  else if (!cur.display_name && name) sbCheck(await sb.from('profiles').update({ display_name: name }).eq('id', user.id));
}

/* ---------- family calendar ---------- */
async function rdCal(fid) {
  const [ev, rs, cm] = await Promise.all([
    sb.from('events').select('*').eq('family_id', fid).order('start_date'),
    sb.from('event_rsvps').select('*').eq('family_id', fid),
    sb.from('event_comments').select('*').eq('family_id', fid).order('created_at')]);
  return { events: sbCheck(ev), rsvps: sbCheck(rs), comments: sbCheck(cm) };
}
function rdLiveCal(fid, cb) {
  let t; const kick = () => { clearTimeout(t); t = setTimeout(cb, 250); };
  const ch = sb.channel(`cal-${fid}-${Math.random().toString(36).slice(2)}`);
  for (const table of ['events', 'event_rsvps', 'event_comments']) {
    ch.on('postgres_changes', { event: 'INSERT', schema: 'public', table, filter: `family_id=eq.${fid}` }, kick)
      .on('postgres_changes', { event: 'UPDATE', schema: 'public', table, filter: `family_id=eq.${fid}` }, kick)
      .on('postgres_changes', { event: 'DELETE', schema: 'public', table }, kick); // deletes can't be filtered by family
  }
  ch.subscribe();
  const vis = () => { if (document.visibilityState === 'visible') kick(); };
  document.addEventListener('visibilitychange', vis);
  return () => { clearTimeout(t); document.removeEventListener('visibilitychange', vis); sb.removeChannel(ch); };
}
async function rdSaveEvent(fid, id, data) {
  if (data.cover_url && data.cover_url.startsWith('data:')) data = { ...data, cover_url: await uploadPhoto(fid, 'event', data.cover_url) };
  if (id) { const r = sbCheck(await sb.from('events').update(data).eq('id', id).select('id')); if (!r.length) { const e = new Error('not allowed'); e.code = 'permission'; throw e; } return id; }
  return sbCheck(await sb.from('events').insert({ ...data, family_id: fid }).select('id').single()).id;
}
async function rdDeleteEvent(id) { const r = sbCheck(await sb.from('events').delete().eq('id', id).select('id')); if (!r.length) { const e = new Error('not allowed'); e.code = 'permission'; throw e; } }
async function rdRsvp(fid, eid, uid, status) { sbCheck(await sb.from('event_rsvps').upsert({ event_id: eid, user_id: uid, family_id: fid, status }, { onConflict: 'event_id,user_id' })); }
async function rdComment(fid, eid, body) { sbCheck(await sb.from('event_comments').insert({ event_id: eid, family_id: fid, body })); }
async function rdDeleteComment(id) { sbCheck(await sb.from('event_comments').delete().eq('id', id)); }

/* ---------- notifications (made by the database) ---------- */
async function rdNotes(fid) { return sbCheck(await sb.from('notifications').select('*').eq('family_id', fid).order('created_at', { ascending: false }).limit(80)); }
async function rdReadNotes(fid) { sbCheck(await sb.from('notifications').update({ read_at: new Date().toISOString() }).eq('family_id', fid).is('read_at', null)); }
function rdLiveNotes(uid, cb) {
  const ch = sb.channel(`notes-${uid}-${Math.random().toString(36).slice(2)}`)
    .on('postgres_changes', { event: 'INSERT', schema: 'public', table: 'notifications', filter: `user_id=eq.${uid}` }, p => cb(p.new))
    .subscribe();
  return () => sb.removeChannel(ch);
}

/* ---------- family memories (private photo bucket "memories") ---------- */
async function rdMem(fid) {
  const [al, ph, tg, cm, rx] = await Promise.all([
    sb.from('albums').select('*').eq('family_id', fid).order('title'),
    sb.from('photos').select('*').eq('family_id', fid).order('created_at', { ascending: false }),
    sb.from('photo_tags').select('photo_id,person_id,tagged_by').eq('family_id', fid),
    sb.from('photo_comments').select('*').eq('family_id', fid).order('created_at'),
    sb.from('photo_reactions').select('photo_id,user_id,emoji').eq('family_id', fid)]);
  return { albums: sbCheck(al), photos: sbCheck(ph), tags: sbCheck(tg), comments: sbCheck(cm), reactions: sbCheck(rx) };
}
function rdLiveMem(fid, cb) {
  let t; const kick = () => { clearTimeout(t); t = setTimeout(cb, 300); };
  const ch = sb.channel(`mem-${fid}-${Math.random().toString(36).slice(2)}`);
  for (const table of ['albums', 'photos', 'photo_tags', 'photo_comments', 'photo_reactions']) {
    ch.on('postgres_changes', { event: 'INSERT', schema: 'public', table, filter: `family_id=eq.${fid}` }, kick)
      .on('postgres_changes', { event: 'UPDATE', schema: 'public', table, filter: `family_id=eq.${fid}` }, kick)
      .on('postgres_changes', { event: 'DELETE', schema: 'public', table }, kick);
  }
  ch.subscribe();
  const vis = () => { if (document.visibilityState === 'visible') kick(); };
  document.addEventListener('visibilitychange', vis);
  return () => { clearTimeout(t); document.removeEventListener('visibilitychange', vis); sb.removeChannel(ch); };
}
/* short-lived private links to the files (only family members get them) */
async function rdSigned(paths) {
  const out = {};
  for (let i = 0; i < paths.length; i += 100) {
    const r = sbCheck(await sb.storage.from('memories').createSignedUrls(paths.slice(i, i + 100), 3600));
    for (const x of r || []) if (x.signedUrl && !x.error) out[x.path] = x.signedUrl;
  }
  return out;
}
async function rdDownloadUrl(path, filename) {
  return sbCheck(await sb.storage.from('memories').createSignedUrl(path, 600, { download: filename || true })).signedUrl;
}
function rdNoRows(r) { if (!r.length) { const e = new Error('not allowed'); e.code = 'permission'; throw e; } }
async function rdAddPhoto(fid, meta, full, thumb, tags) {
  const id = crypto.randomUUID(), path = `${fid}/${id}.jpg`, thumb_path = `${fid}/${id}_t.jpg`;
  const st = sb.storage.from('memories');
  sbCheck(await st.upload(path, full.blob, { contentType: 'image/jpeg', upsert: false }));
  try {
    sbCheck(await st.upload(thumb_path, thumb.blob, { contentType: 'image/jpeg', upsert: false }));
    sbCheck(await sb.from('photos').insert({ ...meta, id, family_id: fid, path, thumb_path, width: full.w, height: full.h }));
  } catch (e) { await st.remove([path, thumb_path]).catch(() => {}); throw e; }
  if (tags && tags.length) sbCheck(await sb.from('photo_tags').insert(tags.map(person_id => ({ photo_id: id, family_id: fid, person_id }))));
  return id;
}
async function rdUpdatePhoto(id, data) { rdNoRows(sbCheck(await sb.from('photos').update(data).eq('id', id).select('id'))); }
async function rdDeletePhoto(ph) {
  rdNoRows(sbCheck(await sb.from('photos').delete().eq('id', ph.id).select('id')));
  await sb.storage.from('memories').remove([ph.path, ph.thumb_path]).catch(() => {});
}
async function rdTag(fid, photo_id, ids) { if (ids.length) sbCheck(await sb.from('photo_tags').insert(ids.map(person_id => ({ photo_id, family_id: fid, person_id })))); }
async function rdUntag(photo_id, person_id) { rdNoRows(sbCheck(await sb.from('photo_tags').delete().eq('photo_id', photo_id).eq('person_id', person_id).select('person_id'))); }
async function rdRequestUntag(photo_id, person_id) { sbCheck(await sb.rpc('request_untag', { pid: photo_id, person: person_id })); }
async function rdAddAlbum(fid, title, description) { return sbCheck(await sb.from('albums').insert({ family_id: fid, title, description: description || '' }).select('id').single()).id; }
async function rdDeleteAlbum(id) { rdNoRows(sbCheck(await sb.from('albums').delete().eq('id', id).select('id'))); }
async function rdPhotoComment(fid, photo_id, body, reply_to) { const row = { photo_id, family_id: fid, body }; if (reply_to) row.reply_to = reply_to; sbCheck(await sb.from('photo_comments').insert(row)); }
async function rdDeletePhotoComment(id) { rdNoRows(sbCheck(await sb.from('photo_comments').delete().eq('id', id).select('id'))); }
async function rdReact(fid, photo_id, uid, emoji) {
  if (!emoji) { sbCheck(await sb.from('photo_reactions').delete().eq('photo_id', photo_id).eq('user_id', uid)); return; }
  sbCheck(await sb.from('photo_reactions').upsert({ photo_id, user_id: uid, family_id: fid, emoji }, { onConflict: 'photo_id,user_id' }));
}
async function rdReadNoteIds(ids) { if (ids.length) sbCheck(await sb.from('notifications').update({ read_at: new Date().toISOString() }).in('id', ids)); }

/* ---------- group members not on Radici yet (they join when they claim their card) ---------- */
async function rdGroupPeople(gids) {
  if (!gids.length) return [];
  return sbCheck(await sb.from('chat_group_people').select('group_id,person_id').in('group_id', gids)) || [];
}
async function rdAddGroupPeople(gid, pids) {
  if (pids.length) sbCheck(await sb.from('chat_group_people').insert(pids.map(person_id => ({ group_id: gid, person_id }))));
}
async function rdRemoveGroupPerson(gid, pid) { sbCheck(await sb.from('chat_group_people').delete().eq('group_id', gid).eq('person_id', pid)); }

/* ---------- profiles: avatar, bio, about me. One per family: nothing follows a person from one tree to another ---------- */
async function rdProfiles(fid, ids) {
  if (!fid || !ids.length) return [];
  const [names, own] = await Promise.all([
    sb.from('profiles').select('id,display_name').in('id', ids),
    sb.from('family_profiles').select('user_id,avatar,bio,about').eq('family_id', fid).in('user_id', ids)]);
  const mine = new Map((sbCheck(own) || []).map(x => [x.user_id, x]));
  return (sbCheck(names) || []).map(n => { const x = mine.get(n.id) || {}; return { ...n, avatar: x.avatar || null, bio: x.bio || null, about: x.about || null }; });
}
async function rdSaveProfile(fid, uid, fields) {
  if (!fid) throw new Error('no family');
  sbCheck(await sb.from('family_profiles').upsert({ family_id: fid, user_id: uid, ...fields, updated_at: new Date().toISOString() }, { onConflict: 'family_id,user_id' }));
}

/* ---------- stories (24 hours, private bucket "stories": <family>/<user>/<id>.jpg) ---------- */
async function rdStories(fid) {
  const rows = sbCheck(await sb.from('stories').select('*').eq('family_id', fid).order('created_at')) || [];
  const ids = rows.map(r => r.id);
  let seen = [];
  if (ids.length) seen = sbCheck(await sb.from('story_views').select('story_id,user_id,viewed_at').in('story_id', ids)) || [];
  return { rows, seen };
}
async function rdAddStory(fid, me, blob, caption) {
  const id = crypto.randomUUID(), path = `${fid}/${me}/${id}.jpg`;
  sbCheck(await sb.storage.from('stories').upload(path, blob, { contentType: 'image/jpeg', upsert: false }));
  try { return sbCheck(await sb.from('stories').insert({ id, family_id: fid, user_id: me, path, caption: caption || null }).select().single()); }
  catch (e) { await sb.storage.from('stories').remove([path]); throw e; }
}
async function rdDeleteStory(s) {
  const r = sbCheck(await sb.from('stories').delete().eq('id', s.id).select('id'));
  rdNoRows(r || []);
  await sb.storage.from('stories').remove([s.path]);
}
async function rdViewStory(id) { const r = await sb.from('story_views').insert({ story_id: id }); if (r.error && r.error.code !== '23505') throw r.error; }
async function rdStoryUrls(paths) {
  const out = {};
  if (!paths.length) return out;
  const r = sbCheck(await sb.storage.from('stories').createSignedUrls(paths, 3600));
  for (const x of r || []) if (x.signedUrl && !x.error) out[x.path] = x.signedUrl;
  return out;
}
function rdLiveStories(fid, cb) {
  const ch = sb.channel(`st-${fid}-${Math.random().toString(36).slice(2)}`)
    .on('postgres_changes', { event: '*', schema: 'public', table: 'stories', filter: `family_id=eq.${fid}` }, () => cb())
    .subscribe();
  return () => sb.removeChannel(ch);
}

/* ---------- family feed: posts (private bucket "posts": <family>/<user>/<id>.jpg + _t.jpg), likes, comments ---------- */
async function rdFeed(fid) {
  const posts = sbCheck(await sb.from('posts').select('*').eq('family_id', fid).order('created_at', { ascending: false }).limit(300)) || [];
  const likes = sbCheck(await sb.from('post_likes').select('post_id,user_id,created_at').eq('family_id', fid)) || [];
  const comments = sbCheck(await sb.from('post_comments').select('*').eq('family_id', fid).order('created_at')) || [];
  return { posts, likes, comments };
}
async function rdAddPost(fid, me, full, thumb, caption) {
  const id = crypto.randomUUID(), path = `${fid}/${me}/${id}.jpg`, thumb_path = `${fid}/${me}/${id}_t.jpg`;
  sbCheck(await sb.storage.from('posts').upload(path, full.blob, { contentType: 'image/jpeg', upsert: false }));
  try {
    sbCheck(await sb.storage.from('posts').upload(thumb_path, thumb.blob, { contentType: 'image/jpeg', upsert: false }));
    return sbCheck(await sb.from('posts').insert({ id, family_id: fid, user_id: me, path, thumb_path, width: full.w, height: full.h, caption: caption || null }).select().single());
  } catch (e) { await sb.storage.from('posts').remove([path, thumb_path]); throw e; }
}
async function rdEditPost(id, caption) { const r = sbCheck(await sb.from('posts').update({ caption: caption || null }).eq('id', id).select('id')); if (!r || !r.length) throw new Error('not allowed'); }
async function rdDeletePost(p) {
  const r = sbCheck(await sb.from('posts').delete().eq('id', p.id).select('id'));
  if (!r || !r.length) { const e = new Error('not allowed'); e.code = 'permission'; throw e; }
  await sb.storage.from('posts').remove([p.path, p.thumb_path]);
}
async function rdLike(pid, on) {
  if (on) { const r = await sb.from('post_likes').insert({ post_id: pid }); if (r.error && r.error.code !== '23505') throw r.error; }
  else sbCheck(await sb.from('post_likes').delete().eq('post_id', pid).eq('user_id', (await sb.auth.getUser()).data.user.id));
}
async function rdPostComment(pid, body, reply_to) { const row = { post_id: pid, body, family_id: '' }; if (reply_to) row.reply_to = reply_to; return sbCheck(await sb.from('post_comments').insert(row).select().single()); }
async function rdDeletePostComment(id) { sbCheck(await sb.from('post_comments').delete().eq('id', id)); }
async function rdPostUrls(paths) {
  const out = {};
  for (let i = 0; i < paths.length; i += 100) {
    const r = sbCheck(await sb.storage.from('posts').createSignedUrls(paths.slice(i, i + 100), 3600));
    for (const x of r || []) if (x.signedUrl && !x.error) out[x.path] = x.signedUrl;
  }
  return out;
}
function rdLiveFeed(fid, cb) {
  let t = null; const go = () => { clearTimeout(t); t = setTimeout(cb, 300); };
  const ch = sb.channel(`feed-${fid}-${Math.random().toString(36).slice(2)}`)
    .on('postgres_changes', { event: '*', schema: 'public', table: 'posts', filter: `family_id=eq.${fid}` }, go)
    .on('postgres_changes', { event: '*', schema: 'public', table: 'post_likes', filter: `family_id=eq.${fid}` }, go)
    .on('postgres_changes', { event: '*', schema: 'public', table: 'post_comments', filter: `family_id=eq.${fid}` }, go)
    .subscribe();
  return () => { clearTimeout(t); sb.removeChannel(ch); };
}

/* ---- XO games (database/13-family-games.sql) ---- */
async function rdGames(fid) { return sbCheck(await sb.from('games').select('*').eq('family_id', fid).order('updated_at', { ascending: false }).limit(60)) || []; }
async function rdNewGame(fid, o_user) { return sbCheck(await sb.from('games').insert({ family_id: fid, o_user }).select('*').single()); }
async function rdGameAnswer(gid, yes) { sbCheck(await sb.rpc('game_answer', { gid, yes })); }
async function rdGameMove(gid, cell) { sbCheck(await sb.rpc('game_move', { gid, cell })); }
async function rdDeleteGame(gid) { sbCheck(await sb.from('games').delete().eq('id', gid)); }
/* Volo game (database/18-volo-game.sql) */
function rdOne(d) { return Array.isArray(d) ? d[0] : d; }
async function rdVoloStart(fid) { return rdOne(sbCheck(await sb.rpc('volo_start', { fid }))); }
async function rdVoloFinish(rid, flaps) { return rdOne(sbCheck(await sb.rpc('volo_finish', { rid, flaps }))); }
async function rdVoloTop(fid) { return sbCheck(await sb.rpc('volo_top', { fid })) || []; }
function rdLiveVolo(fid, cb) {
  const ch = sb.channel(`volo-${fid}-${Math.random().toString(36).slice(2)}`)
    .on('postgres_changes', { event: '*', schema: 'public', table: 'volo_scores', filter: `family_id=eq.${fid}` }, () => cb())
    .subscribe();
  return () => sb.removeChannel(ch);
}
function rdLiveGames(fid, cb) {
  const ch = sb.channel(`xo-${fid}-${Math.random().toString(36).slice(2)}`)
    .on('postgres_changes', { event: 'INSERT', schema: 'public', table: 'games', filter: `family_id=eq.${fid}` }, p => cb('up', p.new))
    .on('postgres_changes', { event: 'UPDATE', schema: 'public', table: 'games', filter: `family_id=eq.${fid}` }, p => cb('up', p.new))
    .on('postgres_changes', { event: 'DELETE', schema: 'public', table: 'games' }, p => cb('del', p.old))
    .subscribe();
  return () => sb.removeChannel(ch);
}
