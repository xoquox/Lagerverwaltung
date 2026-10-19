<?php
/** Only a disposable WordPress instance with an explicit marker can run this fixture. */
$root = $argv[1] ?? '';
if (!is_file($root.'/.lager-mc-test-instance')) { fwrite(STDERR,"Isolated test marker missing\n");exit(2); }
$_SERVER['HTTP_HOST']='woo-test.invalid';
$_SERVER['REQUEST_URI']='/';
require $root.'/wp-load.php';
add_filter('pre_wp_mail',static fn()=>true);
if (!class_exists('LagerMC\\Bridge')) { throw new Exception('Bridge not activated'); }
LagerMC\Bridge::install();
$command = $argv[2] ?? 'tick';
if ($command === 'seed') {
    // Test both HPOS and legacy through the same Woo CRUD exporter.
    $ids=[];
    foreach (['no','yes'] as $hpos) {
        $sync=wc_get_container()->get(\Automattic\WooCommerce\Internal\DataStores\Orders\DataSynchronizer::class);
        $sync->create_database_tables();
        for ($i=0;$i<20 && ($batch=$sync->get_next_batch_to_process(100));$i++) { $sync->process_batch($batch); }
        update_option('woocommerce_custom_orders_table_enabled',$hpos);
        $p=new WC_Product_Simple();
        $p->set_name('Test '.$hpos);$p->set_status('publish');$p->set_sku('FIXTURE-'.$hpos.'-'.time());
        $p->set_manage_stock(true);$p->set_stock_quantity(10);$p->set_regular_price('12.50');$p->set_weight('0.25');$p->save();
        $o=wc_create_order();$o->add_product($p,2);
        $o->set_address(['first_name'=>'Test','last_name'=>'Gast','address_1'=>'Strasse 1','city'=>'Berlin','postcode'=>'12345','country'=>'DE'],'shipping');
        $o->set_billing_email('test@invalid.example');$o->set_currency('EUR');
        $o->calculate_totals();$o->set_status('processing');$o->set_date_paid(time());$o->save();
        wc_reduce_stock_levels($o->get_id());
        $snapshot=LagerMC\Bridge::product($p->get_id());
        if ($snapshot['stock']!==8 || !$snapshot['inventory_supported']) { throw new Exception('Invalid product stock snapshot '.json_encode($snapshot)); }
        $order=LagerMC\Bridge::order($o->get_id());
        if ($order['payment_status']!=='paid' || !$order['items'][0]['stock_reduced']) { throw new Exception('Invalid paid order snapshot'); }
        $ids[$hpos]=['product'=>$p->get_id(),'order'=>$o->get_id(),'line'=>$order['items'][0]['id']];
        LagerMC\Bridge::flush();
    }
    $p=new WC_Product_Simple();$p->set_name('Backorders');$p->set_manage_stock(true);$p->set_stock_quantity(-3);$p->set_backorders('yes');$p->save();
    if (LagerMC\Bridge::product($p->get_id())['inventory_supported']) { throw new Exception('Backorders must be rejected'); }
    update_option('lager_mc_test_fixture',$ids,false);
    file_put_contents($root.'/.lager-mc-fixture.json',json_encode($ids,JSON_THROW_ON_ERROR));
    // Finish initial scan without any HTTP requests.
    for($i=0;$i<20 && !get_option('lager_mc_ready');$i++) { LagerMC\Bridge::tick(); }
    echo json_encode(['capabilities'=>LagerMC\Bridge::capabilities(),'fixture'=>$ids],JSON_THROW_ON_ERROR)."\n";
} elseif ($command==='removed') {
    global $wpdb;
    update_option('lager_mc_catalogue_complete',false,false);
    update_option('lager_mc_scan',['phase'=>'product','last'=>0,'page'=>1],false);
    for($i=0;$i<100 && !get_option('lager_mc_catalogue_complete');$i++) { LagerMC\Bridge::tick(); }
    if (!get_option('lager_mc_catalogue_complete')) { throw new Exception('Fixture catalogue scan incomplete'); }
    $table=$wpdb->prefix.'lager_mc_known_products';
    $events=$wpdb->prefix.'lager_mc_events';
    $create=static function(): WC_Product_Simple {
        $p=new WC_Product_Simple();$p->set_name('Removal fixture');$p->set_status('publish');
        $p->set_sku('REMOVED-'.wp_generate_uuid4());$p->set_manage_stock(true);
        $p->set_stock_quantity(8);$p->set_regular_price('12.50');$p->save();
        LagerMC\Bridge::flush();return $p;
    };
    $known=static fn(int $id): bool=>(bool)$wpdb->get_var($wpdb->prepare("SELECT entity_id FROM $table WHERE entity_id=%d",$id));
    $deleted=static fn(int $id): bool=>(int)$wpdb->get_var($wpdb->prepare("SELECT deleted FROM $events WHERE kind='product' AND entity_id=%d ORDER BY seq DESC LIMIT 1",$id))===1;
    $p=$create();$id=$p->get_id();
    if (!$known($id)) { throw new Exception('Product missing from catalogue'); }
    $p->set_status('draft');$p->save();LagerMC\Bridge::flush();
    if (!$known($id) || $deleted($id)) { throw new Exception('Draft treated as deleted'); }
    wp_trash_post($id);LagerMC\Bridge::flush();
    if ($known($id) || !$deleted($id)) { throw new Exception('Trash not exported'); }
    $p->delete(true);LagerMC\Bridge::flush();
    $missing=$create();$missing_id=$missing->get_id();
    // Simulate a missed delete hook by removing this disposable fixture post directly.
    $wpdb->delete($wpdb->posts,['ID'=>$missing_id]);clean_post_cache($missing_id);
    $previous=get_option('lager_mc_scan');
    update_option('lager_mc_scan',['phase'=>'product_missing','last'=>0,'page'=>1],false);
    LagerMC\Bridge::tick();
    if ($known($missing_id) || !$deleted($missing_id)) { throw new Exception('Full scan missed deleted product'); }
    update_option('lager_mc_scan',$previous,false);
    $parent=new WC_Product_Variable();$parent->set_name('Removal parent');$parent->set_status('publish');$parent->save();
    $child=new WC_Product_Variation();$child->set_parent_id($parent->get_id());
    $child->set_manage_stock(true);$child->set_stock_quantity(2);$child->set_regular_price('2.00');$child->save();
    LagerMC\Bridge::flush();$child_id=$child->get_id();
    if (!$known($child_id)) { throw new Exception('Variation missing from catalogue'); }
    wp_trash_post($parent->get_id());LagerMC\Bridge::flush();
    if ($known($child_id) || !$deleted($child_id)) { throw new Exception('Parent trash missed child'); }
    echo json_encode(['draft_preserved'=>true,'trash_exported'=>true,'missed_hook_reconciled'=>true,'variation_parent_trash'=>true]);
} elseif ($command==='mirror') {
    global $wpdb;
    $p=new WC_Product_Simple();
    $p->set_name('Mirror fixture');$p->set_status('publish');
    $p->set_sku('MIRROR-'.wp_generate_uuid4());$p->set_manage_stock(true);
    $p->set_stock_quantity(1);$p->set_regular_price('12.50');$p->save();
    $table=$wpdb->prefix.'lager_mc_commands';
    $send=static function(array $fields) use ($wpdb,$table,$p): array {
        $key=hash('sha256',wp_generate_uuid4());
        $payload=array_merge(['product_id'=>$p->get_id(),'mirror'=>true,'expires_at'=>time()+60,'expected_stock'=>1,'stock'=>7],$fields);
        if ($wpdb->insert($table,['command_id'=>$key,'kind'=>'inventory','payload'=>wp_json_encode($payload),'created_at'=>gmdate('Y-m-d H:i:s')])===false) {
            throw new Exception($wpdb->last_error);
        }
        LagerMC\Bridge::tick();
        return $wpdb->get_row($wpdb->prepare("SELECT * FROM $table WHERE command_id=%s",$key),ARRAY_A);
    };
    $result=$send([]);
    if ($result['status']!=='done' || LagerMC\Bridge::product($p->get_id())['stock']!==7) {
        throw new Exception('Mirror inventory failed: '.json_encode($result));
    }
    $expired=$send(['expected_stock'=>7,'stock'=>99,'expires_at'=>time()-1]);
    if ($expired['status']!=='failed' || !str_contains($expired['error'],'expired')) { throw new Exception('Expired mirror job accepted'); }
    $conflict=$send(['stock'=>99]);
    if ($conflict['status']!=='failed' || !str_contains($conflict['error'],'conflict')) { throw new Exception('Mirror CAS conflict accepted'); }
    $o=wc_create_order();$o->add_product(wc_get_product($p->get_id()),1);
    $o->set_status('pending');$o->calculate_totals();$o->save();
    wc_reserve_stock_for_order($o);
    if (LagerMC\Bridge::product($p->get_id())['held']!==1) { throw new Exception('Fixture reservation missing'); }
    $held=$send(['expected_stock'=>7,'stock'=>99]);
    wc_release_stock_for_order($o);
    $o->set_status('cancelled');$o->save();
    if ($held['status']!=='failed' || !str_contains($held['error'],'held stock')) { throw new Exception('Reserved Woo stock overwritten'); }
    if (LagerMC\Bridge::product($p->get_id())['stock']!==7) { throw new Exception('Rejected mirror job modified stock'); }
    echo json_encode(['mirror_write'=>true,'expiry_guard'=>true,'stock_conflict_guard'=>true,'reservation_guard'=>true]);
} elseif ($command==='tick') {
    LagerMC\Bridge::tick();
    $error=get_option('lager_mc_error');
    if ($error) { throw new Exception($error); }
    echo "Bridge tick completed\n";
} else { throw new Exception('Unknown fixture command'); }
